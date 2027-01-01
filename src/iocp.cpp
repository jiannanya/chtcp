#include "poller.hpp"
#include <algorithm>
#include <bit>
#include <climits>
#include <cstring>
#include <utility>

namespace chtcp::detail::io {

int socket_error() { return -WSAGetLastError(); }

const char *message(int status) {
  thread_local char text[512];
  const DWORD code = static_cast<DWORD>(status < 0 ? -status : status);
  DWORD len = FormatMessageA(FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS, nullptr,
                             code, 0, text, sizeof(text), nullptr);
  if (!len) return "Socket operation failed";
  while (len && (text[len - 1] == '\n' || text[len - 1] == '\r')) text[--len] = 0;
  return text;
}
const char *resolve_message(int status) { return message(status); }

int init_poller(Loop *loop) {
  WSADATA info{};
  if (const int status = WSAStartup(MAKEWORD(2, 2), &info)) return -status;
  loop->port = CreateIoCompletionPort(INVALID_HANDLE_VALUE, nullptr, 0, 1);
  if (loop->port) return 0;
  const auto error = -static_cast<int>(GetLastError());
  WSACleanup();
  return error;
}

void destroy_poller(Loop *loop) {
  CloseHandle(loop->port);
  WSACleanup();
}

void wake(Loop *loop) { PostQueuedCompletionStatus(loop->port, 0, 0, nullptr); }

namespace {
SOCKET create(int family) {
  return WSASocketW(family, SOCK_STREAM, IPPROTO_TCP, nullptr, 0,
                    WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT);
}

void release(SOCKET &fd) {
  if (fd != invalid) closesocket(std::exchange(fd, invalid));
}

int attach(Loop *loop, Socket *socket, SOCKET fd) {
  if (fd == invalid) return socket_error();
  u_long nonblocking = 1;
  int error = 0;
  if (ioctlsocket(fd, FIONBIO, &nonblocking))
    error = socket_error();
  else if (!CreateIoCompletionPort(reinterpret_cast<HANDLE>(fd), loop->port,
                                   reinterpret_cast<ULONG_PTR>(socket), 0))
    error = -static_cast<int>(GetLastError());
  if (error) {
    closesocket(fd);
  } else {
    // We only wait on the completion port. Keep completion packets enabled
    // even for synchronous success. An unsupported hint is harmless.
    SetFileCompletionNotificationModes(reinterpret_cast<HANDLE>(fd), FILE_SKIP_SET_EVENT_ON_HANDLE);
    socket->fd = fd;
  }
  return error;
}

template <class T> int extension(SOCKET fd, GUID guid, T &function) {
  DWORD bytes{};
  return WSAIoctl(fd, SIO_GET_EXTENSION_FUNCTION_POINTER, &guid, sizeof(guid), &function,
                  sizeof(function), &bytes, nullptr, nullptr)
             ? socket_error()
             : 0;
}

int address_size(const sockaddr *address) {
  return address->sa_family == AF_INET6 ? sizeof(sockaddr_in6) : sizeof(sockaddr_in);
}

// Leave completion notifications enabled even on synchronous success. Only
// the IOCP dispatch path may complete a successfully submitted operation.
int submitted(Socket *socket, bool success) {
  if (!success) {
    const int error = socket_error();
    if (error != -WSA_IO_PENDING) return error;
  }
  ++socket->outstanding;
  return 0;
}

int post_accept(Server *server) {
  server->accepted = create(server->family);
  if (server->accepted == invalid) return socket_error();
  server->input = {};
  DWORD bytes{};
  const auto result = server->accept_ex(server->fd, server->accepted, server->addresses, 0,
                                       server->space, server->space, &bytes, &server->input);
  const int error = submitted(server, result != FALSE);
  if (error) release(server->accepted);
  return error;
}

// Recover from a transient resource failure while replenishing AcceptEx.
// No further notification will arrive until another request is posted.
void rearm_accept(Server *server) {
  if (server->closing) return;
  const int error = post_accept(server);
  if (!error) return;
  server->listen(server, error);
  if (server->closing) return;
  arm(server->loop, &server->retry,
      [](Deadline *alarm) { rearm_accept(static_cast<Server *>(alarm->data)); }, 50);
}

void complete_accept(Server *server, int status) {
  if (server->closing) return;
  if (!status && setsockopt(server->accepted, SOL_SOCKET, SO_UPDATE_ACCEPT_CONTEXT,
                            reinterpret_cast<const char *>(&server->fd), sizeof(server->fd)))
    status = socket_error();
  server->listen(server, status);
  release(server->accepted);
  rearm_accept(server);
}

void complete_connect(Socket *socket, int status) {
  auto *op = std::exchange(socket->connect, nullptr);
  if (!status && setsockopt(socket->fd, SOL_SOCKET, SO_UPDATE_CONNECT_CONTEXT, nullptr, 0))
    status = socket_error();
  op->callback(op, status);
}

// Let IOCP deliver short messages directly, avoiding a second recv. Bound
// all outstanding payload buffers to 64 KiB across the entire process.
// Only a short send predicts a short reply. Consecutive reads of a stream
// use the large receive path even if the peer produces tiny writes.
constexpr unsigned small_size = 512;
constexpr unsigned groups = 2;
alignas(4096) char small_reads[groups * 64][small_size];
constinit std::atomic<std::uint64_t> occupied[groups]{};

std::uint8_t claim_slot() {
  for (unsigned i = 0; i < groups; ++i) {
    auto bits = occupied[i].load(std::memory_order_relaxed);
    while (bits != UINT64_MAX) {
      const unsigned index = std::countr_one(bits);
      const auto mask = std::uint64_t{1} << index;
      if (occupied[i].compare_exchange_weak(bits, bits | mask, std::memory_order_acquire,
                                           std::memory_order_relaxed))
        return static_cast<std::uint8_t>(64 * i + index + 1);
    }
  }
  return 0;
}

void return_slot(Socket *socket) {
  if (!socket->read_slot) return;
  const unsigned index = std::exchange(socket->read_slot, 0) - 1;
  occupied[index / 64].fetch_and(~(std::uint64_t{1} << (index % 64)), std::memory_order_release);
}

int post_read(Socket *socket) {
  // Change the slot only between submissions. A simultaneous send can
  // update the prediction but cannot invalidate a pending receive.
  if (std::exchange(socket->short_write, false)) {
    if (!socket->read_slot) socket->read_slot = claim_slot();
  } else {
    return_slot(socket);
  }
  socket->input = {};
  WSABUF buffer{};
  if (socket->read_slot) buffer = {small_size, small_reads[socket->read_slot - 1]};
  DWORD flags = 0;
  int status = WSARecv(socket->fd, &buffer, 1, nullptr, &flags, &socket->input, nullptr);
  const int error = submitted(socket, status == 0);
  if (error == -WSAENOBUFS && socket->read_slot) {
    // No completion is pending. Retry without pinning a payload buffer.
    return_slot(socket);
    return post_read(socket);
  }
  socket->reading = !error;
  return error;
}

void complete_read(Socket *socket, int status, DWORD bytes) {
  // A callback can synchronously arm the next read. Keep reading set until
  // this burst ends, so it cannot post a second operation on the same input.
  for (unsigned i = 0; i < 32 && socket->receive && !socket->closing; ++i) {
    Buffer buffer{};
    int count = status;
    if (!status && i == 0 && socket->read_slot) {
      count = eof;
      if (bytes) {
        // The caller may keep the delivered chunk beyond the next receive.
        socket->allocate(socket, bytes, &buffer);
        count = -WSAENOBUFS;
        if (buffer.base && bytes <= buffer.len) {
          std::memcpy(buffer.base, small_reads[socket->read_slot - 1], bytes);
          count = static_cast<int>(bytes);
        }
        if (bytes == small_size) return_slot(socket);
      }
    } else if (!status) {
      socket->allocate(socket, 0, &buffer);
      if (buffer.base) {
        count = recv(socket->fd, buffer.base, static_cast<int>(buffer.len), 0);
        if (count == 0)
          count = eof;
        else if (count == SOCKET_ERROR) {
          count = socket_error();
          if (count == again) count = 0;
        }
      } else
        count = -WSAENOBUFS;
    }
    socket->receive(socket, count, &buffer);
    // A large transfer can arrive in partial blocks. If the consumer
    // immediately rearmed, drain the next one without another IOCP trip.
    // Short messages and would-block still return to the readiness wait.
    if (count < static_cast<int>(read_block_size / 2) && !(i == 0 && bytes == small_size)) break;
  }
  socket->reading = false;
  if (socket->receive && !socket->closing) {
    if (int error = post_read(socket)) {
      Buffer empty{};
      socket->receive(socket, error, &empty);
    }
  }
}

unsigned gather(WSABUF *output, const Buffer *buffers, unsigned count, std::size_t left = INT_MAX) {
  unsigned n = 0;
  for (; n < count && left; ++n) {
    const auto bytes = std::min(left, buffers[n].len);
    output[n] = {static_cast<ULONG>(bytes), buffers[n].base};
    left -= bytes;
  }
  return n;
}

int post_write(Socket *socket, Write *op) {
  WSABUF slices[3];
  // Bound the memory Winsock can pin per request and revisit the write
  // deadline between submissions. consume() preserves partial slices.
  constexpr std::size_t window = 256 * 1024;
  const auto count = gather(slices, op->buffers.data(), op->count, window);
  op->output = {};
  int status = WSASend(socket->fd, slices, count, nullptr, 0, &op->output, nullptr);
  return submitted(socket, status == 0);
}

void complete_write(Socket *socket, int status, DWORD bytes) {
  auto *op = socket->write;
  if (!status && consume(op, bytes) == again) {
    status = bytes ? post_write(socket, op) : -WSAECONNRESET;
    if (!status) return;
  }
  socket->write = nullptr;
  op->callback(op, status);
}

int completion_error(Socket *socket, const OVERLAPPED_ENTRY &entry) {
  if (socket->closing) return -WSA_OPERATION_ABORTED;
  if (!entry.Internal) return 0;
  DWORD transferred{}, flags{};
  if (WSAGetOverlappedResult(socket->fd, entry.lpOverlapped, &transferred, FALSE, &flags)) return 0;
  return socket_error();
}
} // namespace

void poll(Loop *loop, int timeout) {
  OVERLAPPED_ENTRY entries[128];
  ULONG count{};
  const auto ok = GetQueuedCompletionStatusEx(loop->port, entries, 128, &count,
                                              static_cast<DWORD>(timeout), FALSE);
  loop->clock = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now().time_since_epoch())
                    .count();
  if (!ok) return;
  for (ULONG i = 0; i < count; ++i) {
    const auto &entry = entries[i];
    if (!entry.lpOverlapped) {
      dispatch_posts(loop);
      continue;
    }
    auto *socket = reinterpret_cast<Socket *>(entry.lpCompletionKey);
    const int error = completion_error(socket, entry);
    if (entry.lpOverlapped != &socket->input)
      complete_write(socket, error, entry.dwNumberOfBytesTransferred);
    else if (socket->kind == Kind::listener)
      complete_accept(static_cast<Server *>(socket), error);
    else if (socket->connect)
      complete_connect(socket, error);
    else
      complete_read(socket, error, entry.dwNumberOfBytesTransferred);
    // The callback may both close the socket and destroy the request. Keep
    // the socket alive through this callback and any queued cancellations.
    if (--socket->outstanding == 0 && socket->closing) queue_close(socket);
  }
}

int tcp_init_ex(Loop *loop, Socket *socket, int family) {
  if (auto error = attach(loop, socket, create(family))) return error;
  return tcp_init(loop, socket);
}

int tcp_bind(Socket *socket, const sockaddr *address, unsigned) {
  if (address->sa_family == AF_INET6) {
    int off = 0;
    if (setsockopt(socket->fd, IPPROTO_IPV6, IPV6_V6ONLY, reinterpret_cast<const char *>(&off),
                   sizeof(off)))
      return socket_error();
  }
  if (::bind(socket->fd, address, address_size(address))) return socket_error();
  return 0;
}

int listen(Server *server, int backlog, void (*callback)(Server *, int)) {
  if (::listen(server->fd, backlog)) return socket_error();
  sockaddr_storage local{};
  int size = sizeof(local);
  if (auto error = tcp_getsockname(server, reinterpret_cast<sockaddr *>(&local), &size))
    return error;
  server->family = local.ss_family;
  if (auto error = extension(server->fd, WSAID_ACCEPTEX, server->accept_ex)) return error;
  if (extension(server->fd, WSAID_GETACCEPTEXSOCKADDRS, server->get_addresses))
    server->get_addresses = nullptr;
  server->kind = Kind::listener;
  server->listen = callback;
  return post_accept(server);
}

int accept(Server *server, Stream *peer, sockaddr_storage &address) {
  if (server->accepted == invalid) return again;
  if (int error = attach(peer->loop, peer, std::exchange(server->accepted, invalid))) return error;
  // AcceptEx already returned both addresses. Some providers only expose
  // AcceptEx, so retain getpeername as the fallback.
  if (server->get_addresses) {
    sockaddr *local{}, *remote{};
    int local_len{}, remote_len{};
    server->get_addresses(server->addresses, 0, server->space, server->space,
                          &local, &local_len, &remote, &remote_len);
    if (remote && remote_len >= address_size(remote) &&
        remote_len <= static_cast<int>(sizeof(address))) {
      std::memcpy(&address, remote, remote_len);
      return 0;
    }
  }
  int len = sizeof(address);
  if (getpeername(peer->fd, reinterpret_cast<sockaddr *>(&address), &len)) address = {};
  return 0;
}

int tcp_connect(Connect *op, Socket *socket, const sockaddr *address,
                void (*callback)(Connect *, int)) {
  const auto family = address->sa_family;
  if (auto error = attach(socket->loop, socket, create(family))) return error;
  LPFN_CONNECTEX connect_ex{};
  if (auto error = extension(socket->fd, WSAID_CONNECTEX, connect_ex)) return error;
  sockaddr_storage local{};
  local.ss_family = family;
  if (::bind(socket->fd, reinterpret_cast<const sockaddr *>(&local), address_size(address)))
    return socket_error();
  const auto result =
      connect_ex(socket->fd, address, address_size(address), nullptr, 0, nullptr, &socket->input);
  if (int error = submitted(socket, result != FALSE)) return error;
  socket->connect = op;
  op->callback = callback;
  return 0;
}

std::size_t queued_bytes(Stream *socket) {
  u_long count{};
  return ioctlsocket(socket->fd, FIONREAD, &count) == 0 ? count : 0;
}

int read_start(Stream *socket, void (*allocate)(Handle *, std::size_t, Buffer *),
               void (*receive)(Stream *, std::ptrdiff_t, const Buffer *)) {
  if (!socket->reading) {
    if (auto error = post_read(socket)) return error;
  }
  socket->allocate = allocate;
  socket->receive = receive;
  return 0;
}

void read_stop(Stream *socket) { socket->receive = nullptr; }

int try_write(Stream *socket, const Buffer *buffers, unsigned count) {
  if (count > 16) return -WSAEINVAL;
  if (count == 1) {
    const auto size = std::min<std::size_t>(buffers[0].len, INT_MAX);
    const int sent = send(socket->fd, buffers[0].base, static_cast<int>(size), 0);
    socket->short_write = sent > 0 && size < small_size;
    return sent == SOCKET_ERROR ? socket_error() : sent;
  }
  WSABUF slices[16];
  const auto n = gather(slices, buffers, count);
  DWORD bytes{};
  if (WSASend(socket->fd, slices, n, &bytes, 0, nullptr, nullptr)) return socket_error();
  socket->short_write = bytes > 0 && bytes < small_size;
  return static_cast<int>(bytes);
}

int write(Write *op, Stream *socket, const Buffer *buffers, unsigned count,
          void (*callback)(Write *, int)) {
  if (count > op->buffers.size()) return -WSAEINVAL;
  op->count = count;
  op->callback = callback;
  std::copy_n(buffers, count, op->buffers.begin());
  if (int error = post_write(socket, op)) return error;
  socket->short_write = false;
  socket->write = op;
  return 0;
}

void shutdown_socket(Socket *socket) {
  release(socket->fd);
  if (socket->kind == Kind::listener) {
    auto *server = static_cast<Server *>(socket);
    disarm(server->loop, &server->retry);
    release(server->accepted);
  }
}

// IOCP delivers all outstanding cancellations before the close is queued.
void finish_socket(Socket *socket) { return_slot(socket); }
} // namespace chtcp::detail::io
