#include "poller.hpp"
#include <algorithm>
#include <climits>
#include <cstring>
#include <fcntl.h>
#include <sys/ioctl.h>
#include <sys/uio.h>
#include <utility>
#ifdef __linux__
#include <sys/epoll.h>
#include <sys/eventfd.h>
#else
#include <sys/event.h>
#endif

namespace chtcp::detail::io {
namespace {
constexpr unsigned input = 1;
constexpr unsigned output = 2;

std::uint64_t poll_time() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

#ifndef __linux__
int configure(int fd) {
  if (fcntl(fd, F_SETFD, FD_CLOEXEC) < 0 || fcntl(fd, F_SETFL, O_NONBLOCK) < 0) return -errno;
  const int enabled = 1;
  if (setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled))) return -errno;
  return 0;
}
#endif

int open_socket(Socket *socket, int family) {
#ifdef __linux__
  socket->fd = ::socket(family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, IPPROTO_TCP);
  if (socket->fd < 0) return -errno;
#else
  socket->fd = ::socket(family, SOCK_STREAM, IPPROTO_TCP);
  if (socket->fd < 0) return -errno;
  if (const int error = configure(socket->fd)) {
    ::close(std::exchange(socket->fd, invalid));
    return error;
  }
#endif
  return 0;
}

// The socket remains alive through every event in a poll batch, even if an
// earlier callback closed its fd and the kernel has already reused the number.
int watch(Socket *socket, unsigned mask) {
  if (socket->watching == mask) return 0;
#ifdef __linux__
  epoll_event event{};
  event.data.ptr = socket;
  if (mask & input) event.events |= EPOLLIN;
  if (mask & output) event.events |= EPOLLOUT;
  const int op = !mask ? EPOLL_CTL_DEL : !socket->watching ? EPOLL_CTL_ADD : EPOLL_CTL_MOD;
  if (epoll_ctl(socket->loop->poller, op, socket->fd, &event)) return -errno;
#else
  const auto filter = (socket->watching ^ mask) & input ? EVFILT_READ : EVFILT_WRITE;
  struct kevent change;
  const auto flags = (mask & ~socket->watching) ? EV_ADD : EV_DELETE;
  EV_SET(&change, socket->fd, filter, flags, 0, 0, socket);
  int status;
  do {
    status = kevent(socket->loop->poller, &change, 1, nullptr, 0, nullptr);
  } while (status < 0 && errno == EINTR);
  if (status < 0 && !(flags == EV_DELETE && errno == ENOENT)) return -errno;
#endif
  socket->watching = static_cast<unsigned char>(mask);
  return 0;
}

void restore_accept(Deadline *alarm) {
  auto *server = static_cast<Server *>(alarm->data);
  if (!server->closing && watch(server, input))
    arm(server->loop, alarm, restore_accept, 50);
}

void accept_ready(Server *server) {
  for (unsigned i = 0; i < 32 && !server->closing; ++i) {
    auto *address = reinterpret_cast<sockaddr *>(&server->address);
    socklen_t length = sizeof(server->address);
#ifdef __linux__
    const int peer = accept4(server->fd, address, &length, SOCK_NONBLOCK | SOCK_CLOEXEC);
#else
    const int peer = ::accept(server->fd, address, &length);
#endif
    if (peer < 0) {
      const int error = errno;
      if (error == EINTR || error == ECONNABORTED) continue;
      if (error == EAGAIN || error == EWOULDBLOCK) break;
      // A pending connection keeps a level-triggered poller ready even
      // when the process cannot open another descriptor. Back off instead
      // of spinning and starving the sockets that could free resources.
      if ((error == EMFILE || error == ENFILE || error == ENOBUFS || error == ENOMEM) &&
          !watch(server, 0))
        arm(server->loop, &server->retry, restore_accept, 50);
      server->listen(server, -error);
      break;
    }
#ifndef __linux__
    if (configure(peer)) {
      ::close(peer);
      continue;
    }
#endif
    server->accepted = peer;
    server->listen(server, 0);
    if (server->accepted != invalid) ::close(std::exchange(server->accepted, invalid));
  }
}

void readable(Socket *socket, std::size_t available) {
  if (socket->kind == Kind::listener) {
    accept_ready(static_cast<Server *>(socket));
    return;
  }
  if (!socket->receive) {
    // A consumer is suspended. Drop the interest only when more bytes
    // actually arrive to avoid two control syscalls for every short read.
    watch(socket, socket->watching & ~input);
    return;
  }
  // A full block usually means more data is already buffered. A consumer
  // must explicitly rearm the read after each delivery. Limit the burst to
  // keep other peers and timers responsive.
  for (unsigned i = 0; i < 32; ++i) {
    Buffer buffer{};
    socket->allocate(socket, available, &buffer);
    ssize_t count = -ENOMEM;
    if (buffer.base) {
      do {
        count = ::read(socket->fd, buffer.base, buffer.len);
      } while (count < 0 && errno == EINTR);
      if (count == 0)
        count = eof;
      else if (count < 0)
        count = errno == EAGAIN ? 0 : -errno;
    }
#ifdef __linux__
    // For a run of small packets, avoid queuing new epoll notifications
    // while the consumer is processing this one. The next read_start
    // restores level-triggered interest, including bytes already waiting.
    // Leave request/reply traffic and full-sized reads registered.
    const bool short_read = count > 0 && count < 1024;
    if (short_read && socket->short_read && socket->watching == input)
      watch(socket, 0);
    socket->short_read = short_read;
#endif
    socket->receive(socket, count, &buffer);
    // Filling a right-sized allocation can exhaust a short readiness
    // notification. Only a full transport block warrants another probe.
    if (count < static_cast<ssize_t>(read_block_size) || socket->closing || !socket->receive)
      break;
    available -= std::min(available, read_block_size);
  }
}

int advance(Socket *socket, Write *write) {
  const int sent = try_write(socket, write->buffers.data(), write->count);
  return sent < 0 ? sent : consume(write, sent);
}

void writable(Socket *socket) {
  if (socket->connect) {
    auto *op = std::exchange(socket->connect, nullptr);
    int error = 0;
    socklen_t size = sizeof(error);
    if (getsockopt(socket->fd, SOL_SOCKET, SO_ERROR, &error, &size) != 0) error = errno;
    watch(socket, socket->watching & ~output);
    op->callback(op, -error);
  } else if (socket->write && !socket->queued) {
    const int result = advance(socket, socket->write);
    if (result == again) return;
    watch(socket, socket->watching & ~output);
    auto *op = std::exchange(socket->write, nullptr);
    op->callback(op, result);
  }
}

void complete_writes(Loop *loop) {
  auto *socket = std::exchange(loop->ready, nullptr);
  loop->last_ready = nullptr;
  while (socket) {
    auto *next = socket->next_ready;
    socket->queued = false;
    if (!socket->closing) {
      auto *op = std::exchange(socket->write, nullptr);
      op->callback(op, 0);
    }
    socket = next;
  }
}

socklen_t address_size(const sockaddr *addr) {
  return addr->sa_family == AF_INET6 ? sizeof(sockaddr_in6) : sizeof(sockaddr_in);
}
} // namespace

int socket_error() { return -errno; }
const char *resolve_message(int status) { return gai_strerror(status); }
const char *message(int status) { return std::strerror(status < 0 ? -status : status); }

int init_poller(Loop *loop) {
#ifdef __linux__
  loop->poller = epoll_create1(EPOLL_CLOEXEC);
  if (loop->poller < 0) return -errno;
  loop->wake = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  epoll_event event{};
  event.events = EPOLLIN;
  if (loop->wake < 0 || epoll_ctl(loop->poller, EPOLL_CTL_ADD, loop->wake, &event) != 0) {
#else
  loop->poller = kqueue();
  if (loop->poller < 0) return -errno;
  struct kevent change;
  EV_SET(&change, 1, EVFILT_USER, EV_ADD | EV_CLEAR, 0, 0, nullptr);
  if (fcntl(loop->poller, F_SETFD, FD_CLOEXEC) < 0 ||
      kevent(loop->poller, &change, 1, nullptr, 0, nullptr) < 0) {
#endif
    const auto error = -errno;
    destroy_poller(loop);
    return error;
  }
  return 0;
}

void destroy_poller(Loop *loop) {
  if (loop->wake >= 0) ::close(loop->wake);
  ::close(loop->poller);
}

void wake(Loop *loop) {
#ifdef __linux__
  const std::uint64_t one = 1;
  while (::write(loop->wake, &one, sizeof(one)) < 0 && errno == EINTR) {
  }
#else
  struct kevent change;
  EV_SET(&change, 1, EVFILT_USER, 0, NOTE_TRIGGER, 0, nullptr);
  while (kevent(loop->poller, &change, 1, nullptr, 0, nullptr) < 0 && errno == EINTR) {
  }
#endif
}

void poll(Loop *loop, int timeout) {
#ifdef __linux__
  epoll_event events[128];
  const int count = epoll_wait(loop->poller, events, 128, timeout);
#else
  struct kevent events[128];
  timespec delay{timeout / 1000, (timeout % 1000) * 1000000L};
  const int count = kevent(loop->poller, nullptr, 0, events, 128, timeout < 0 ? nullptr : &delay);
#endif
  loop->clock = poll_time();
  for (int i = 0; i < count; ++i) {
#ifdef __linux__
    auto *socket = static_cast<Socket *>(events[i].data.ptr);
    if (!socket) {
      std::uint64_t value;
      while (::read(loop->wake, &value, sizeof(value)) < 0 && errno == EINTR) {
      }
      dispatch_posts(loop);
      continue;
    }
    const std::size_t available = 0;
    const auto mask = events[i].events;
    const bool ready_to_read = mask & (EPOLLIN | EPOLLERR | EPOLLHUP);
    const bool ready_to_write = mask & (EPOLLOUT | EPOLLERR | EPOLLHUP);
#else
    if (events[i].filter == EVFILT_USER) {
      dispatch_posts(loop);
      continue;
    }
    auto *socket = static_cast<Socket *>(events[i].udata);
    const auto available = events[i].data > 0 ? static_cast<std::size_t>(events[i].data) : 0;
    const bool ready_to_read = events[i].filter == EVFILT_READ;
    const bool ready_to_write = events[i].filter == EVFILT_WRITE;
#endif
    if (ready_to_write && !socket->closing && (socket->watching & output)) writable(socket);
    if (ready_to_read && !socket->closing && (socket->watching & input))
      readable(socket, available);
  }
  if (!loop->ready) return;
#if defined(__APPLE__) || defined(__linux__)
  // A single stream of small writes can keep completing synchronously.
  // Avoid an empty poll between each completion, but poll again on a
  // change of writer, a close, a due timer or the next millisecond tick.
  for (unsigned i = 0; i < 16; ++i) {
    auto *writer = loop->ready;
    const bool single = writer == loop->last_ready;
    complete_writes(loop);
    if (!single || loop->ready != writer || loop->last_ready != writer || loop->closing ||
        (!loop->timers.empty() && loop->timers.front()->deadline <= loop->clock) ||
        poll_time() != loop->clock)
      break;
  }
#else
  complete_writes(loop);
#endif
}

int tcp_init_ex(Loop *loop, Socket *socket, int family) {
  if (auto error = open_socket(socket, family)) return error;
  return tcp_init(loop, socket);
}

int tcp_bind(Socket *socket, const sockaddr *address, unsigned) {
  if (::bind(socket->fd, address, address_size(address))) return -errno;
  return 0;
}

int listen(Server *server, int backlog, void (*callback)(Server *, int)) {
  if (::listen(server->fd, backlog)) return -errno;
  server->kind = Kind::listener;
  server->listen = callback;
  return watch(server, input);
}

int accept(Server *server, Stream *socket, sockaddr_storage &peer) {
  if (server->accepted == invalid) return again;
  socket->fd = std::exchange(server->accepted, invalid);
  peer = server->address;
  return 0;
}

int tcp_connect(Connect *op, Socket *socket, const sockaddr *address,
                void (*callback)(Connect *, int)) {
  if (auto error = open_socket(socket, address->sa_family)) return error;
  if (::connect(socket->fd, address, address_size(address)) && errno != EINPROGRESS &&
      errno != EINTR)
    return -errno;
  if (auto error = watch(socket, output)) return error;
  op->callback = callback;
  socket->connect = op;
  return 0;
}

std::size_t queued_bytes(Stream *socket) {
  int count{};
  return ioctl(socket->fd, FIONREAD, &count) == 0 && count > 0 ? count : 0;
}

int read_start(Stream *socket, void (*allocate)(Handle *, std::size_t, Buffer *),
               void (*receive)(Stream *, std::ptrdiff_t, const Buffer *)) {
  if (auto error = watch(socket, socket->watching | input)) return error;
  socket->allocate = allocate;
  socket->receive = receive;
  return 0;
}

void read_stop(Stream *socket) { socket->receive = nullptr; }

int try_write(Stream *socket, const Buffer *buffers, unsigned count) {
#ifdef __linux__
  socket->short_read = false;
#endif
  if (count > 16) return -EINVAL;
  if (count == 1) {
    ssize_t n;
    do {
      const auto size = std::min<std::size_t>(buffers[0].len, INT_MAX);
#ifdef __linux__
      n = send(socket->fd, buffers[0].base, size, MSG_NOSIGNAL);
#else
      n = ::write(socket->fd, buffers[0].base, size);
#endif
    } while (n < 0 && errno == EINTR);
    return n < 0 ? -errno : static_cast<int>(n);
  }
  iovec slices[16];
  std::size_t left = INT_MAX;
  unsigned n = 0;
  for (; n < count && left; ++n) {
    const auto bytes = std::min(buffers[n].len, left);
    slices[n] = {buffers[n].base, bytes};
    left -= bytes;
  }
  ssize_t sent;
  do {
#ifdef __linux__
    msghdr msg{};
    msg.msg_iov = slices;
    msg.msg_iovlen = n;
    sent = sendmsg(socket->fd, &msg, MSG_NOSIGNAL);
#else
    sent = writev(socket->fd, slices, static_cast<int>(n));
#endif
  } while (sent < 0 && errno == EINTR);
  return sent < 0 ? -errno : static_cast<int>(sent);
}

int write(Write *op, Stream *socket, const Buffer *buffers, unsigned count,
          void (*callback)(Write *, int)) {
  if (count > op->buffers.size()) return -EINVAL;
  op->count = count;
  op->callback = callback;
  std::copy_n(buffers, count, op->buffers.begin());
  const int result = advance(socket, op);
  if (result == again) {
    if (auto error = watch(socket, socket->watching | output)) return error;
  } else {
    if (result < 0) return result;
    // Always defer the continuation. Synchronous success can itself be
    // the fairness yield requested by an uninterrupted burst of writes.
    auto *loop = socket->loop;
    socket->next_ready = nullptr;
    socket->queued = true;
    if (loop->last_ready)
      loop->last_ready->next_ready = socket;
    else
      loop->ready = socket;
    loop->last_ready = socket;
  }
  socket->write = op;
  return 0;
}

void shutdown_socket(Socket *socket) {
  if (socket->fd != invalid) ::close(std::exchange(socket->fd, invalid));
  if (socket->kind == Kind::listener) {
    auto *server = static_cast<Server *>(socket);
    disarm(server->loop, &server->retry);
    if (server->accepted != invalid) ::close(std::exchange(server->accepted, invalid));
    return;
  }
  if (socket->queued) {
    // A callback may close another peer in this or the next ready batch.
    auto *loop = socket->loop;
    Socket *previous = nullptr;
    for (auto *peer = loop->ready; peer; peer = peer->next_ready) {
      if (peer == socket) {
        if (previous)
          previous->next_ready = peer->next_ready;
        else
          loop->ready = peer->next_ready;
        if (loop->last_ready == peer) loop->last_ready = previous;
        break;
      }
      previous = peer;
    }
  }
}

void finish_socket(Socket *socket) {
  if (auto *op = std::exchange(socket->connect, nullptr)) op->callback(op, -ECANCELED);
  if (auto *op = std::exchange(socket->write, nullptr)) op->callback(op, -ECANCELED);
}
} // namespace chtcp::detail::io
