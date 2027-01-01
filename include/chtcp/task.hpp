#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>

namespace chtcp {

using namespace std::chrono_literals;

template <class T> class Task;

namespace detail {

// A blocking get() lends a waiter to the producer. Its lifetime ends only
// after notify() releases the mutex, even if completion wins the race with
// cv.wait(). Observing the completion word alone would be too early.
struct TaskWaiter {
  std::mutex mutex;
  std::condition_variable cv;
  bool signalled{false};

  void notify() noexcept {
    std::lock_guard lock(mutex);
    signalled = true;
    cv.notify_one();
  }

  template <class State> void wait(State &state) noexcept {
    // Only the single consumer can register a waiter. The release side of
    // the CAS makes the pointer visible before publish() observes parked.
    state.block = this;
    auto expected = State::unclaimed;
    if (state.handoff.compare_exchange_strong(expected, State::parked, std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
      std::unique_lock lock(mutex);
      cv.wait(lock, [this] { return signalled; });
    } else {
      while (expected != State::completed) {
        std::this_thread::yield();
        expected = state.handoff.load(std::memory_order_acquire);
      }
    }
    state.block = nullptr;
  }
};

template <class T> struct TaskValue : std::optional<T> {
  T &&take() { return std::move(**this); }
};

// Completion channel shared between a coroutine and its single consumer.
//
// One atomic word carries the whole hand-off. It holds either a sentinel (no
// consumer yet / a thread is parked / already completed) or the address of the
// awaiting coroutine. Awaiting is therefore a single compare-exchange with no
// lock and no condition variable, which matters because every coroutine in the
// library hosts one of these and the previous mutex + condition variable pair
// dominated the cost of short-lived internal coroutines. Only a blocking
// consumer pays for a condition variable, and only the ones that actually
// block: that object is created lazily in wait(), so the coroutine-to-coroutine
// case -- every request on the hot path -- stays allocation-free.
//
// The state lives inside the coroutine frame, so a coroutine costs exactly one
// allocation instead of a frame plus a control block. Frame lifetime is tracked
// with `references`: one reference for the Task handed back to the caller and
// one held by the running coroutine itself, released at the final suspend
// point. The second reference is what keeps a frame alive when its Task is
// abandoned while a callback still has to resume it.
template <class T> struct TaskState {
  // Sentinels for `handoff`. A registered coroutine always contributes a real
  // address, which is above both values.
  static constexpr std::uintptr_t unclaimed = 0;
  static constexpr std::uintptr_t completed = 1;
  static constexpr std::uintptr_t parked = 2;

  std::atomic<std::uintptr_t> handoff{unclaimed};
  std::atomic<unsigned> references{2};
  TaskValue<T> value;
  std::exception_ptr exception;
  TaskWaiter *block{nullptr};

  [[nodiscard]] bool done() const noexcept {
    return handoff.load(std::memory_order_acquire) == completed;
  }

  // Publishes completion. The result must already be stored in value/exception.
  void publish() noexcept {
    const auto previous = handoff.exchange(completed, std::memory_order_acq_rel);
    if (previous > parked) {
      std::coroutine_handle<>::from_address(reinterpret_cast<void *>(previous)).resume();
      return;
    }
    if (previous == parked) block->notify();
  }

  // Registers `continuation` unless completion already happened, in which case
  // the awaiter must not suspend.
  [[nodiscard]] bool suspend(std::coroutine_handle<> continuation) noexcept {
    const auto address = reinterpret_cast<std::uintptr_t>(continuation.address());
    auto expected = unclaimed;
    for (;;) {
      if (handoff.compare_exchange_strong(expected, address, std::memory_order_acq_rel,
                                          std::memory_order_acquire))
        return true;
      if (expected == completed) return false;
      // Only a blocking consumer can own the word without being registered
      // above. Poll until it leaves, which happens when the result is
      // published; parking instead would block on a value nobody notifies.
      expected = unclaimed;
      std::this_thread::yield();
    }
  }

  void wait() noexcept {
    if (!done()) TaskWaiter{}.wait(*this);
  }
};

template <> struct TaskState<void> {
  static constexpr std::uintptr_t unclaimed = 0;
  static constexpr std::uintptr_t completed = 1;
  static constexpr std::uintptr_t parked = 2;

  std::atomic<std::uintptr_t> handoff{unclaimed};
  std::atomic<unsigned> references{2};
  std::exception_ptr exception;
  TaskWaiter *block{nullptr};

  [[nodiscard]] bool done() const noexcept {
    return handoff.load(std::memory_order_acquire) == completed;
  }

  void publish() noexcept {
    const auto previous = handoff.exchange(completed, std::memory_order_acq_rel);
    if (previous > parked) {
      std::coroutine_handle<>::from_address(reinterpret_cast<void *>(previous)).resume();
      return;
    }
    if (previous == parked) block->notify();
  }

  [[nodiscard]] bool suspend(std::coroutine_handle<> continuation) noexcept {
    const auto address = reinterpret_cast<std::uintptr_t>(continuation.address());
    auto expected = unclaimed;
    for (;;) {
      if (handoff.compare_exchange_strong(expected, address, std::memory_order_acq_rel,
                                          std::memory_order_acquire))
        return true;
      if (expected == completed) return false;
      expected = unclaimed;
      std::this_thread::yield();
    }
  }

  void wait() noexcept {
    if (!done()) TaskWaiter{}.wait(*this);
  }
};

// Drops one reference and reports whether the caller took the last one, in
// which case the frame hosting this state has to be destroyed. Deliberately a
// free function: the state lives inside that frame, so nothing may touch it
// after the decrement, and the short-circuit guarantees `done()` is evaluated
// only while this caller still holds the state alive. The reference count is
// also what makes the hand-off race-free -- exactly one of the two parties that
// can drop the final reference observes the transition to zero.
template <class State> [[nodiscard]] bool release_task_state(State &state) noexcept {
  return state.references.fetch_sub(1, std::memory_order_acq_rel) == 1 && state.done();
}

// Final suspend point of every Task. The result is already in the frame when
// publish() runs, so resuming the consumer here is safe. The coroutine then
// releases its own reference: if that was the last one nobody else can hold the
// frame, so returning false lets the run-time destroy it; otherwise the frame
// stays alive for the consumer that still holds a reference.
struct TaskFinalAwaiter {
  bool await_ready() const noexcept { return false; }
  template <class Promise>
  static bool await_suspend(std::coroutine_handle<Promise> frame) noexcept {
    Promise &promise = frame.promise();
    promise.state.publish();
    return !release_task_state(promise.state);
  }
  void await_resume() const noexcept {}
};

} // namespace detail

// A small executor-neutral C++20 coroutine result. Network operations resume
// on the I/O loop that owns them; get() may be used by blocking callers.
//
// The result state lives inside the coroutine frame and is reference counted by
// hand, so a coroutine allocates exactly one block -- the frame -- instead of a
// frame plus a control block. A Task and the Awaiter created from it each hold
// one reference; the frame is destroyed by whichever party drops the last one
// once the result has been published, or by the run-time when the coroutine
// finishes with no consumer left.
template <class T> class [[nodiscard]] Task {
public:
  using state_type = detail::TaskState<T>;

  struct promise_type {
    state_type state{};

    Task get_return_object() noexcept {
      return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    std::suspend_never initial_suspend() const noexcept { return {}; }
    detail::TaskFinalAwaiter final_suspend() const noexcept { return {}; }
    template <class U> void return_value(U &&result) {
      state.value.emplace(std::forward<U>(result));
    }
    void unhandled_exception() noexcept { state.exception = std::current_exception(); }
  };

  Task() noexcept = default;
  Task(Task &&other) noexcept : frame_(std::exchange(other.frame_, {})) {}
  Task &operator=(Task &&other) noexcept {
    if (this != &other) {
      release();
      frame_ = std::exchange(other.frame_, {});
    }
    return *this;
  }
  Task(const Task &) = delete;
  Task &operator=(const Task &) = delete;
  ~Task() { release(); }

  [[nodiscard]] bool ready() const noexcept { return !frame_ || frame_.promise().state.done(); }

  T get() {
    if (!frame_) throw std::logic_error("Empty chtcp::Task");
    const auto frame = std::exchange(frame_, {});
    auto &state = frame.promise().state;
    state.wait();
    // Everything is copied out of the state before the reference is dropped,
    // because releasing the last one destroys the frame that stores it.
    if (state.exception) {
      const auto failure = state.exception;
      if (detail::release_task_state(state)) frame.destroy();
      std::rethrow_exception(failure);
    }
    T result = state.value.take();
    if (detail::release_task_state(state)) frame.destroy();
    return result;
  }

  struct Awaiter {
    std::coroutine_handle<promise_type> frame{};

    Awaiter() noexcept = default;
    explicit Awaiter(std::coroutine_handle<promise_type> frame) noexcept : frame(frame) {}
    Awaiter(Awaiter &&other) noexcept : frame(std::exchange(other.frame, {})) {}
    Awaiter(const Awaiter &) = delete;
    Awaiter &operator=(const Awaiter &) = delete;
    Awaiter &operator=(Awaiter &&) = delete;
    // A parent coroutine destroyed while suspended must not strand the
    // reference it holds over the task it was awaiting.
    ~Awaiter() { release(); }

    [[nodiscard]] bool await_ready() const noexcept {
      return !frame || frame.promise().state.done();
    }
    bool await_suspend(std::coroutine_handle<> continuation) noexcept {
      return frame && frame.promise().state.suspend(continuation);
    }
    T await_resume() {
      if (!frame) throw std::logic_error("Empty chtcp::Task");
      const auto owner = std::exchange(frame, {});
      auto &state = owner.promise().state;
      if (state.exception) {
        const auto failure = state.exception;
        if (detail::release_task_state(state)) owner.destroy();
        std::rethrow_exception(failure);
      }
      T result = state.value.take();
      if (detail::release_task_state(state)) owner.destroy();
      return result;
    }

  private:
    void release() noexcept {
      if (!frame) return;
      const auto owner = std::exchange(frame, {});
      Task::discard(owner);
    }
  };

  Awaiter operator co_await() && noexcept { return Awaiter{std::exchange(frame_, {})}; }

private:
  explicit Task(std::coroutine_handle<promise_type> frame) noexcept : frame_(frame) {}

  static void discard(std::coroutine_handle<promise_type> frame) noexcept {
    auto &state = frame.promise().state;
    if (detail::release_task_state(state)) frame.destroy();
  }

  void release() noexcept {
    if (frame_) discard(std::exchange(frame_, {}));
  }

  std::coroutine_handle<promise_type> frame_{};
};

template <> class [[nodiscard]] Task<void> {
public:
  using state_type = detail::TaskState<void>;

  struct promise_type {
    state_type state{};

    Task get_return_object() noexcept {
      return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    std::suspend_never initial_suspend() const noexcept { return {}; }
    detail::TaskFinalAwaiter final_suspend() const noexcept { return {}; }
    void return_void() const noexcept {}
    void unhandled_exception() noexcept { state.exception = std::current_exception(); }
  };

  Task() noexcept = default;
  Task(Task &&other) noexcept : frame_(std::exchange(other.frame_, {})) {}
  Task &operator=(Task &&other) noexcept {
    if (this != &other) {
      release();
      frame_ = std::exchange(other.frame_, {});
    }
    return *this;
  }
  Task(const Task &) = delete;
  Task &operator=(const Task &) = delete;
  ~Task() { release(); }

  [[nodiscard]] bool ready() const noexcept { return !frame_ || frame_.promise().state.done(); }
  void get() {
    if (!frame_) throw std::logic_error("Empty chtcp::Task");
    const auto frame = std::exchange(frame_, {});
    auto &state = frame.promise().state;
    state.wait();
    const auto failure = state.exception;
    if (detail::release_task_state(state)) frame.destroy();
    if (failure) std::rethrow_exception(failure);
  }
  struct Awaiter {
    std::coroutine_handle<promise_type> frame{};

    Awaiter() noexcept = default;
    explicit Awaiter(std::coroutine_handle<promise_type> frame) noexcept : frame(frame) {}
    Awaiter(Awaiter &&other) noexcept : frame(std::exchange(other.frame, {})) {}
    Awaiter(const Awaiter &) = delete;
    Awaiter &operator=(const Awaiter &) = delete;
    Awaiter &operator=(Awaiter &&) = delete;
    ~Awaiter() { release(); }

    [[nodiscard]] bool await_ready() const noexcept {
      return !frame || frame.promise().state.done();
    }
    bool await_suspend(std::coroutine_handle<> continuation) noexcept {
      return frame && frame.promise().state.suspend(continuation);
    }
    void await_resume() {
      if (!frame) throw std::logic_error("Empty chtcp::Task");
      const auto owner = std::exchange(frame, {});
      auto &state = owner.promise().state;
      const auto failure = state.exception;
      if (detail::release_task_state(state)) owner.destroy();
      if (failure) std::rethrow_exception(failure);
    }

  private:
    void release() noexcept {
      if (!frame) return;
      const auto owner = std::exchange(frame, {});
      if (detail::release_task_state(owner.promise().state)) owner.destroy();
    }
  };
  Awaiter operator co_await() && noexcept { return Awaiter{std::exchange(frame_, {})}; }

private:
  explicit Task(std::coroutine_handle<promise_type> frame) noexcept : frame_(frame) {}

  void release() noexcept {
    if (!frame_) return;
    const auto frame = std::exchange(frame_, {});
    if (detail::release_task_state(frame.promise().state)) frame.destroy();
  }

  std::coroutine_handle<promise_type> frame_{};
};

} // namespace chtcp
