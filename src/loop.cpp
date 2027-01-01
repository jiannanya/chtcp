#include "poller.hpp"
#include <algorithm>
#include <climits>
#include <condition_variable>
#include <cstring>
#ifndef _WIN32
#include <net/if.h>
#endif
#include <thread>
#include <utility>

namespace chtcp::detail::io {
namespace {
std::uint64_t ticks() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

// An indexed heap allows stop and deadline changes without allocating a node
// or leaving a stale entry that points into a destroyed coroutine frame.
using Heap = std::vector<Deadline *>;
void put(Heap &heap, std::size_t i, Deadline *timer) {
  timer->position = i;
  heap[i] = timer;
}

void adjust(Heap &heap, std::size_t i, Deadline *timer) {
  if (i && heap[(i - 1) / 2]->deadline > timer->deadline) {
    do {
      const auto parent = (i - 1) / 2;
      put(heap, i, heap[parent]);
      i = parent;
    } while (i && heap[(i - 1) / 2]->deadline > timer->deadline);
  } else {
    while (i < heap.size() / 2) {
      auto child = 2 * i + 1;
      if (child + 1 < heap.size() && heap[child + 1]->deadline < heap[child]->deadline) ++child;
      if (timer->deadline <= heap[child]->deadline) break;
      put(heap, i, heap[child]);
      i = child;
    }
  }
  put(heap, i, timer);
}

int wait_time(Loop *loop) {
  if (loop->closing) return 0;
#ifndef _WIN32
  if (loop->ready) return 0;
#endif
  if (loop->timers.empty()) return -1;
  const auto when = loop->timers.front()->deadline;
  if (when <= loop->clock) return 0;
  return static_cast<int>(std::min<std::uint64_t>(when - loop->clock, INT_MAX));
}

void dispatch_timers(Loop *loop) {
  // Bound chains of immediate re-arms so timers cannot starve socket I/O.
  auto remaining = loop->timers.size();
  while (remaining-- && !loop->timers.empty()) {
    auto *timer = loop->timers.front();
    if (timer->deadline > loop->clock) break;
    disarm(loop, timer);
    timer->callback(timer);
  }
}

void dispatch_closes(Loop *loop) {
  // Poll results and posted work can both refer to handles from this turn.
  // Destruction happens only when the whole batch has finished dispatching.
  auto *handle = std::exchange(loop->closing, nullptr);
  while (handle) {
    auto *next = handle->next_close;
    if (handle->kind == Kind::socket) finish_socket(static_cast<Socket *>(handle));
    --loop->handles;
    if (handle->on_close) handle->on_close(handle);
    handle = next;
  }
}

class Workers {
public:
  Workers() {
    try {
      for (auto &thread : threads_) thread = std::thread([this] { process(); });
    } catch (...) {
      shutdown();
      throw;
    }
  }
  ~Workers() { shutdown(); }

  void submit(Work *work) {
    {
      std::lock_guard lock(mutex_);
      work->next = nullptr;
      if (tail_)
        tail_->next = work;
      else
        head_ = work;
      tail_ = work;
    }
    ready_.notify_one();
  }

private:
  void shutdown() {
    {
      std::lock_guard lock(mutex_);
      stop_ = true;
    }
    ready_.notify_all();
    for (auto &thread : threads_)
      if (thread.joinable()) thread.join();
  }
  void process() {
    for (;;) {
      Work *work;
      {
        std::unique_lock lock(mutex_);
        ready_.wait(lock, [this] { return head_ || stop_; });
        if (!head_) return;
        work = head_;
        head_ = work->next;
        if (!head_) tail_ = nullptr;
      }
      work->execute(work);
      async_send(&work->done);
    }
  }
  std::array<std::thread, 4> threads_;
  std::mutex mutex_;
  std::condition_variable ready_;
  Work *head_{};
  Work *tail_{};
  bool stop_{};
};

void complete_work(Async *async) {
  close(async, [](Handle *handle) {
    auto *work = static_cast<Work *>(handle->data);
    work->complete(work, 0);
  });
}
} // namespace

int loop_init(Loop *loop) {
  loop->clock = ticks();
  return init_poller(loop);
}

void loop_close(Loop *loop) { destroy_poller(loop); }

void run(Loop *loop, int) {
  while (loop->handles) {
    loop->clock = ticks();
    dispatch_timers(loop);
    poll(loop, wait_time(loop));
    dispatch_closes(loop);
  }
}

int async_init(Loop *loop, Async *async, void (*callback)(Async *)) {
  async->kind = Kind::async;
  async->loop = loop;
  async->callback = callback;
  ++loop->handles;
  return 0;
}

void async_send(Async *async) {
  auto *loop = async->loop;
  std::lock_guard lock(loop->mutex);
  if (async->posted || async->closing) return;
  async->posted = true;
  async->next = nullptr;
  if (loop->last_posted)
    loop->last_posted->next = async;
  else
    loop->posted = async;
  loop->last_posted = async;
  if (loop->posted == async) wake(loop);
}

void dispatch_posts(Loop *loop) {
  // Detach a batch so a callback reposting itself waits for the next turn.
  // Claim the first item under the same lock. A lone wakeup is the hot path.
  Async *item;
  Async *next;
  {
    std::lock_guard lock(loop->mutex);
    item = std::exchange(loop->posted, nullptr);
    if (!item) return;
    loop->last_posted = nullptr;
    next = item->next;
    item->posted = false;
  }
  for (;;) {
    if (!item->closing) item->callback(item);
    if (!next) break;
    std::lock_guard lock(loop->mutex);
    item = next;
    next = item->next;
    item->posted = false;
  }
}

int timer_init(Loop *loop, Timer *timer) {
  timer->kind = Kind::timer;
  timer->loop = loop;
  ++loop->handles;
  return 0;
}

void arm(Loop *loop, Deadline *timer, void (*callback)(Deadline *), std::uint64_t delay) {
  auto &heap = loop->timers;
  timer->callback = callback;
  timer->deadline = std::min(delay, UINT64_MAX - loop->clock) + loop->clock;
  if (timer->position == SIZE_MAX) {
    heap.push_back(timer);
    timer->position = heap.size() - 1;
  }
  adjust(heap, timer->position, timer);
}

void disarm(Loop *loop, Deadline *timer) {
  const auto i = std::exchange(timer->position, SIZE_MAX);
  if (i == SIZE_MAX) return;
  auto &heap = loop->timers;
  auto *last = heap.back();
  heap.pop_back();
  if (i != heap.size()) adjust(heap, i, last);
}

int timer_start(Timer *timer, void (*callback)(Timer *), std::uint64_t delay, unsigned) {
  timer->callback = callback;
  timer->alarm.data = timer;
  arm(timer->loop, &timer->alarm, [](Deadline *alarm) {
    auto *timer = static_cast<Timer *>(alarm->data);
    timer->callback(timer);
  }, delay);
  return 0;
}

void timer_stop(Timer *timer) { disarm(timer->loop, &timer->alarm); }

void queue_close(Handle *handle) {
  handle->next_close = std::exchange(handle->loop->closing, handle);
}

void close(Handle *handle, void (*callback)(Handle *)) {
  if (handle->closing) return;
  handle->on_close = callback;
  if (handle->kind == Kind::async) {
    auto *loop = handle->loop;
    std::lock_guard lock(loop->mutex);
    handle->closing = true;
    auto *async = static_cast<Async *>(handle);
    if (async->posted) {
      Async *prev = nullptr;
      for (auto *it = loop->posted; it; it = it->next) {
        if (it == async) {
          if (prev)
            prev->next = it->next;
          else
            loop->posted = it->next;
          if (loop->last_posted == it) loop->last_posted = prev;
          break;
        }
        prev = it;
      }
    }
  } else {
    handle->closing = true;
    if (handle->kind == Kind::timer)
      timer_stop(static_cast<Timer *>(handle));
    else {
      auto *socket = static_cast<Socket *>(handle);
      shutdown_socket(socket);
#ifdef _WIN32
      if (socket->outstanding) return;
#endif
    }
  }
  queue_close(handle);
}

int queue_work(Loop *loop, Work *work, void (*execute)(Work *), void (*complete)(Work *, int)) {
  Workers *pool;
  try {
    static Workers shared;
    pool = &shared;
  } catch (...) {
    return again;
  }
  work->execute = execute;
  work->complete = complete;
  work->done.data = work;
  async_init(loop, &work->done, complete_work);
  pool->submit(work);
  return 0;
}

int resolve(Loop *loop, Lookup *request, void (*complete)(Lookup *, int, addrinfo *),
            const char *host, const char *service, const addrinfo *hints) {
  request->work.data = request;
  request->host = host;
  request->service = service;
  request->hints = *hints;
  request->complete = complete;
  return queue_work(
      loop, &request->work,
      [](Work *work) {
        auto *item = static_cast<Lookup *>(work->data);
        if (!item->cancelled.load())
          item->result = getaddrinfo(item->host, item->service, &item->hints, &item->addresses);
      },
      [](Work *work, int) {
        auto *item = static_cast<Lookup *>(work->data);
        item->complete(item, item->result, item->addresses);
      });
}

int parse_ip(int family, const char *text, void *output) {
  return inet_pton(family, text, output) == 1 ? 0 : -EINVAL;
}
int ip4_addr(const char *host, int port, sockaddr_in *addr) {
  addr->sin_family = AF_INET;
  addr->sin_port = htons(static_cast<std::uint16_t>(port));
  return parse_ip(AF_INET, host, &addr->sin_addr);
}
int ip6_addr(const char *host, int port, sockaddr_in6 *addr) {
  addr->sin6_family = AF_INET6;
  addr->sin6_port = htons(static_cast<std::uint16_t>(port));
#ifndef _WIN32
  if (const char *scope = std::strchr(host, '%')) {
    char address[INET6_ADDRSTRLEN]{};
    const auto length = static_cast<std::size_t>(scope - host);
    if (length >= sizeof(address)) return -EINVAL;
    std::memcpy(address, host, length);
    addr->sin6_scope_id = if_nametoindex(scope + 1);
    if (!addr->sin6_scope_id) return -EINVAL;
    return parse_ip(AF_INET6, address, &addr->sin6_addr);
  }
#endif
  return parse_ip(AF_INET6, host, &addr->sin6_addr);
}
void ip4_name(const sockaddr_in *addr, char *text, std::size_t len) {
  inet_ntop(AF_INET, &addr->sin_addr, text, static_cast<socklen_t>(len));
}
void ip6_name(const sockaddr_in6 *addr, char *text, std::size_t len) {
  inet_ntop(AF_INET6, &addr->sin6_addr, text, static_cast<socklen_t>(len));
}
int tcp_init(Loop *loop, Socket *socket) {
  socket->loop = loop;
  socket->kind = Kind::socket;
  ++loop->handles;
  return 0;
}
int descriptor(const Handle *h, Descriptor *out) {
  const auto fd = static_cast<const Socket *>(h)->fd;
#ifdef _WIN32
  *out = reinterpret_cast<HANDLE>(fd);
#else
  *out = fd;
#endif
  return fd == invalid ? -EBADF : 0;
}
namespace {
int set(Socket *socket, int level, int key, int value) {
  return setsockopt(socket->fd, level, key, reinterpret_cast<const char *>(&value),
                    sizeof(value)) == 0
             ? 0
             : socket_error();
}
} // namespace
int send_buffer_size(Handle *h, int *size) {
  return set(static_cast<Socket *>(h), SOL_SOCKET, SO_SNDBUF, *size);
}
int recv_buffer_size(Handle *h, int *size) {
  return set(static_cast<Socket *>(h), SOL_SOCKET, SO_RCVBUF, *size);
}
int tcp_nodelay(Socket *socket, int enabled) {
  return set(socket, IPPROTO_TCP, TCP_NODELAY, enabled);
}
int tcp_getsockname(Socket *socket, sockaddr *address, int *len) {
  auto n = static_cast<socklen_t>(*len);
  const int status = getsockname(socket->fd, address, &n);
  *len = static_cast<int>(n);
  return status ? socket_error() : 0;
}
int tcp_getpeername(Socket *socket, sockaddr *address, int *len) {
  auto n = static_cast<socklen_t>(*len);
  const int status = getpeername(socket->fd, address, &n);
  *len = static_cast<int>(n);
  return status ? socket_error() : 0;
}
} // namespace chtcp::detail::io
