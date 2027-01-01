#pragma once

#include <chtcp/read_chunk.hpp>
#include <chtcp/detail/io.hpp>
#include <atomic>
#include <chrono>
#include <coroutine>
#include <exception>
#include <functional>
#include <future>
#include <thread>
#include <vector>

namespace chtcp::detail {

inline constexpr std::size_t read_block_size = 32 * 1024;
inline constexpr std::size_t tls_record_size = 16 * 1024;

class Runtime : public std::enable_shared_from_this<Runtime> {
public:
  static std::shared_ptr<Runtime> create();
  Runtime();
  ~Runtime();
  Runtime(const Runtime &) = delete;
  Runtime &operator=(const Runtime &) = delete;

  // Callbacks that are already running on this runtime's loop are invoked
  // directly, so the common on-loop path never builds a type-erased
  // std::function or touches the cross-thread queue.
  template <class Callback> void post(Callback &&callback) {
    if (on_loop_thread()) {
      std::forward<Callback>(callback)();
      return;
    }
    post_remote(std::function<void()>(std::forward<Callback>(callback)));
  }
  void stop();
  [[nodiscard]] bool on_loop_thread() const noexcept;
  [[nodiscard]] io::Loop *loop() noexcept { return &loop_; }

private:
  static void async_callback(io::Async *handle);
  void drain();
  void post_remote(std::function<void()> callback);

  io::Loop loop_{};
  io::Async async_{};
  std::mutex queue_mutex_;
  std::vector<std::function<void()>> queue_;
  // Loop-thread-only scratch for the batch currently being drained.
  std::vector<std::function<void()>> drain_scratch_;
  std::thread thread_;
  std::thread::id thread_id_{};
  std::promise<void> ready_;
  std::atomic_bool stopping_{false};
  bool release_on_exit_{false};

  // Only the loop thread touches this count, including during startup
  // and failure cleanup. Listeners and timers do not contribute.
public:
  void track_socket() noexcept { ++sockets_; }
  void untrack_socket() noexcept { --sockets_; }
  bool sole_socket() const noexcept { return sockets_ == 1; }

private:
  std::uint32_t sockets_{0};
};

Runtime *current_runtime() noexcept;
bool after_read(std::coroutine_handle<> continuation) noexcept;
void stop_runtime(std::shared_ptr<Runtime> runtime) noexcept;

// Hands the current coroutine back to a runtime's loop. This is a plain awaiter
// rather than a Task so that the common no-op case (the coroutine already runs
// on the target loop) costs neither a coroutine frame nor a TaskState
// allocation.
template <class Handle> class ResumeOnAwaiter {
public:
  explicit ResumeOnAwaiter(Handle runtime) : runtime_(std::move(runtime)) {}
  [[nodiscard]] bool await_ready() const noexcept { return runtime_->on_loop_thread(); }
  void await_suspend(std::coroutine_handle<> continuation) {
    runtime_->post([continuation] { continuation.resume(); });
  }
  void await_resume() const noexcept {}

private:
  Handle runtime_;
};

inline auto resume_on(std::shared_ptr<Runtime> runtime) {
  return ResumeOnAwaiter(std::move(runtime));
}

// For coroutines that already keep their loop alive across every suspension.
inline auto resume_on(Runtime &runtime) { return ResumeOnAwaiter(&runtime); }

char *try_read_block(bool short_lived) noexcept;
extern thread_local std::coroutine_handle<> *following_read;

struct SleepState {
  io::Timer timer{};
  std::shared_ptr<SleepState> self_keep;
  std::coroutine_handle<> continuation;
};

struct SleepAwaiter {
  std::chrono::milliseconds duration;
  std::shared_ptr<SleepState> state{std::make_shared<SleepState>()};
  bool await_ready() const noexcept { return duration.count() <= 0; }
  void await_suspend(std::coroutine_handle<> continuation) {
    state->continuation = continuation;
    if (auto *runtime = detail::current_runtime()) {
      state->self_keep = state;
      state->timer.data = state.get();
      io::timer_init(runtime->loop(), &state->timer);
      io::timer_start(
          &state->timer,
          [](io::Timer *timer) {
            io::timer_stop(timer);
            io::close(reinterpret_cast<io::Handle *>(timer), [](io::Handle *handle) {
              auto *state = static_cast<SleepState *>(handle->data);
              auto self = state->self_keep;
              state->self_keep.reset();
              state->continuation.resume();
            });
          },
          static_cast<std::uint64_t>(std::max<std::int64_t>(1, duration.count())), 0);
    } else {
      auto state_copy = state;
      std::thread([state_copy, duration = duration] {
        std::this_thread::sleep_for(duration);
        state_copy->continuation.resume();
      }).detach();
    }
  }
  void await_resume() const noexcept {}
};

} // namespace chtcp::detail
