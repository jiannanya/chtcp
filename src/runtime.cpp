#include <chtcp/detail/runtime.hpp>
#include <algorithm>

namespace chtcp::detail {
thread_local std::coroutine_handle<> *following_read{};

namespace {
thread_local Runtime *active_runtime = nullptr;

// Keep scratch space bounded even when every client owns a separate loop.
// Prefer the last successful slot to avoid moving hot buffers between cores.
// A callback never waits for another reader to release a slot. The
// retention flag only limits the number of suspended borrowers. Each
// slot's busy flag synchronizes access to its data and retained bit.
constinit std::atomic_flag retained_block{};

struct ReadBlock {
  alignas(128) std::atomic_flag busy{};
  // Only accessed by the exclusive owner while busy.
  bool retained{};
  alignas(128) char data[read_block_size];

  char *acquire() noexcept {
    if (busy.test(std::memory_order_relaxed) || busy.test_and_set(std::memory_order_acquire))
      return nullptr;
    return data;
  }
  bool retain() noexcept {
    if (retained) return true;
    if (retained_block.test(std::memory_order_relaxed) ||
        retained_block.test_and_set(std::memory_order_relaxed))
      return false;
    retained = true;
    return true;
  }
  void release() noexcept {
    if (retained) {
      retained = false;
      retained_block.clear(std::memory_order_relaxed);
    }
    busy.clear(std::memory_order_release);
  }
};
// Concurrent loops may still be parsing a complete first read when
// another socket becomes ready. Four zero-initialized blocks cover that
// overlap without adding storage per runtime or per connection.
constexpr unsigned immediate_blocks = 4;
// At most one block can be retained across an awaited body callback,
// including a block that initially held a frame header. The extra slot
// leaves four available for immediate readers even if that callback stalls.
constinit ReadBlock read_blocks[immediate_blocks + 1]{};
thread_local unsigned preferred_block = 0;

std::string io_message(int status) {
  const char *message = io::message(status);
  return message ? std::string(message) : std::string("I/O error");
}

} // namespace

// A stream can outlive its Context and release the final reference on the
// loop itself. Hand destruction to the end of run() instead of self-joining.
std::shared_ptr<Runtime> Runtime::create() {
  return {new Runtime, [](Runtime *loop) {
            if (!loop->on_loop_thread()) {
              delete loop;
              return;
            }
            loop->release_on_exit_ = true;
            loop->state_ = State::stopping;
            io::close(io::handle(&loop->async_), nullptr);
          }};
}

Runtime::Runtime() {
  const int loop_status = io::loop_init(&loop_);
  if (loop_status != 0)
    throw std::runtime_error("io::loop_init failed: " + io_message(loop_status));
  async_.data = this;
  const int async_status = io::async_init(&loop_, &async_, &Runtime::async_callback);
  if (async_status != 0) {
    io::loop_close(&loop_);
    throw std::runtime_error("io::async_init failed: " + io_message(async_status));
  }
  // The poller and its wakeup are live before thread creation. A caller
  // can enqueue work immediately, even if the thread has not started yet.
  try {
    thread_ = std::thread([this] {
      active_runtime = this;
      io::run(&loop_, io::run_default);
      // A callback may request shutdown. Finish polling pending timers,
      // socket cancellations and close callbacks before releasing the poller.
      io::loop_close(&loop_);
      active_runtime = nullptr;
      if (release_on_exit_) {
        thread_.detach();
        state_ = State::stopped;
        delete this;
      }
    });
  } catch (...) {
    io::loop_close(&loop_);
    throw;
  }
}

Runtime::~Runtime() { stop(); }

void Runtime::post_remote(std::function<void()> callback) {
  if (!callback) return;
  {
    std::lock_guard lock(queue_mutex_);
    if (state_ != State::running) return;
    queue_.push_back(std::move(callback));
    // Only the first producer since the last batch swap needs to wake
    // the loop. All later posts travel with that batch.
    if (queue_.size() != 1) return;
  }
  io::async_send(&async_);
}

void Runtime::async_callback(io::Async *handle) { static_cast<Runtime *>(handle->data)->drain(); }

void Runtime::drain() {
  // Swap whole batches under the lock and run them on the loop. Small
  // batches reuse the two vectors without allocating on every wake-up.
  {
    std::lock_guard lock(queue_mutex_);
    std::swap(drain_scratch_, queue_);
  }
  for (auto &callback : drain_scratch_) {
    try {
      callback();
    } catch (...) {
    }
  }
  // Bound the storage retained by each batch after a burst of remote posts.
  // Destroy callbacks outside the lock, including on the release path.
  constexpr std::size_t retained = 4096 / sizeof(std::function<void()>);
  if (drain_scratch_.capacity() > retained)
    decltype(drain_scratch_){}.swap(drain_scratch_);
  else
    drain_scratch_.clear();
}

void Runtime::stop() {
  auto state = State::running;
  if (state_.compare_exchange_strong(state, State::stopping)) {
    {
      std::lock_guard lock(queue_mutex_);
      queue_.push_back([this] { io::close(io::handle(&async_), nullptr); });
    }
    io::async_send(&async_);
  }
  if (on_loop_thread()) return;
  // Only one caller may join a std::thread. Other owners still need the
  // guarantee that all callbacks have finished when stop() returns.
  state = State::stopping;
  if (state_.compare_exchange_strong(state, State::joining)) {
    thread_.join();
    state_ = State::stopped;
    state_.notify_all();
  } else if (state == State::joining) {
    state_.wait(State::joining);
  }
}

bool Runtime::on_loop_thread() const noexcept { return active_runtime == this; }

Runtime *current_runtime() noexcept { return active_runtime; }

bool after_read(std::coroutine_handle<> continuation) noexcept {
  if (!following_read || *following_read) return false;
  *following_read = continuation;
  return true;
}

void stop_runtime(std::shared_ptr<Runtime> runtime) noexcept {
  if (!runtime) return;
  if (!runtime->on_loop_thread()) {
    runtime->stop();
    return;
  }
  try {
    auto shutdown_runtime = runtime;
    std::thread([shutdown_runtime = std::move(shutdown_runtime)] {
      shutdown_runtime->stop();
    }).detach();
    runtime.reset();
  } catch (...) {
    // Retain the runtime if the shutdown handoff cannot allocate a thread. This
    // is preferable to destroying a live I/O loop from its own callback.
    static std::mutex retained_mutex;
    static std::vector<std::shared_ptr<Runtime>> retained;
    std::lock_guard lock(retained_mutex);
    retained.push_back(std::move(runtime));
  }
}

char *try_read_block(bool short_lived) noexcept {
  if (short_lived) {
    for (unsigned i = 0; i < immediate_blocks; ++i) {
      const auto index = (preferred_block + i) % immediate_blocks;
      if (auto *bytes = read_blocks[index].acquire()) {
        preferred_block = index;
        return bytes;
      }
    }
  } else if (retained_block.test(std::memory_order_relaxed)) {
    return nullptr;
  }
  auto &last = read_blocks[immediate_blocks];
  auto *bytes = last.acquire();
  if (bytes && !short_lived && !last.retain()) {
    last.release();
    return nullptr;
  }
  return bytes;
}

} // namespace chtcp::detail

namespace chtcp {
bool ReadChunk::retain() noexcept {
  for (auto &slot : detail::read_blocks)
    if (data() == slot.data) return slot.retain();
  // A heap fallback can be a full transport block for a tiny body.
  return false;
}

void ReadChunk::Release::operator()(char *bytes) const noexcept {
  for (auto &slot : detail::read_blocks) {
    if (bytes == slot.data) {
      slot.release();
      return;
    }
  }
  delete[] bytes;
}

} // namespace chtcp
