#pragma once

#ifdef CHTCP_NATIVE
#include <chtcp/detail/native.hpp>
#else

// Only this backend binding depends on the event library. All names below
// are private to the implementation and resolved at compile time.
#include <uv.h>
#include <cstddef>
#include <cstdint>

namespace chtcp::detail::io {

using Async = uv_async_t;
using Buffer = uv_buf_t;
using Connect = uv_connect_t;
using Lookup = uv_getaddrinfo_t;
using Handle = uv_handle_t;
using Loop = uv_loop_t;
using Descriptor = uv_os_fd_t;
using Request = uv_req_t;
using Stream = uv_stream_t;
using Socket = uv_tcp_t;
using Timer = uv_timer_t;
using Work = uv_work_t;
using Write = uv_write_t;

inline constexpr auto run_default = UV_RUN_DEFAULT;
inline constexpr auto eof = UV_EOF;
inline constexpr auto timed_out = UV_ETIMEDOUT;
inline constexpr auto again = UV_EAGAIN;
inline constexpr auto not_supported = UV_ENOSYS;

inline constexpr auto accept = &uv_accept;
inline constexpr auto async_init = &uv_async_init;
inline constexpr auto async_send = &uv_async_send;
inline void cancel(Lookup *request) { uv_cancel(reinterpret_cast<Request *>(request)); }
template <class T> inline Handle *handle(T *value) { return reinterpret_cast<Handle *>(value); }
inline Stream *stream(Socket *value) { return reinterpret_cast<Stream *>(value); }
#ifdef _WIN32
// Limit the bytes that one overlapped send can pin. Save the offset into
// the original gather list so the same request can submit the next window.
inline unsigned write_window(Buffer *buffers, unsigned count, std::size_t &offset) {
  constexpr std::size_t window = 256 * 1024;
  auto left = window;
  for (unsigned i = 0; i < count; ++i) {
    if (buffers[i].len > left) {
      offset += window;
      if (!left) return i;
      buffers[i].len = static_cast<decltype(buffers[i].len)>(left);
      return i + 1;
    }
    left -= buffers[i].len;
  }
  offset = SIZE_MAX;
  return count;
}

// A very recent overlapped send can still be entering the provider's
// queue. Give cancellation another turn if no request is visible yet.
inline bool defer_write_close(Socket *socket) {
  Descriptor fd;
  if (!uv_stream_get_write_queue_size(stream(socket)) || uv_fileno(handle(socket), &fd))
    return false;
  if (CancelIoEx(fd, nullptr) || GetLastError() != ERROR_NOT_FOUND) return false;
  uv_update_time(socket->loop);
  return true;
}
#endif
inline constexpr auto close = &uv_close;
inline constexpr auto descriptor = &uv_fileno;
inline constexpr auto free_addresses = &uv_freeaddrinfo;
inline constexpr auto ip4_addr = &uv_ip4_addr;
inline constexpr auto ip4_name = &uv_ip4_name;
inline constexpr auto ip6_addr = &uv_ip6_addr;
inline constexpr auto ip6_name = &uv_ip6_name;
inline constexpr auto is_closing = &uv_is_closing;
inline constexpr auto listen = &uv_listen;
inline constexpr auto loop_close = &uv_loop_close;
inline constexpr auto loop_init = &uv_loop_init;
inline constexpr auto resolve_message = &uv_strerror;
inline constexpr auto message = &uv_strerror;
inline constexpr auto now = &uv_now;
inline constexpr auto parse_ip = &uv_inet_pton;
inline constexpr auto queue_work = &uv_queue_work;
inline constexpr auto read_start = &uv_read_start;
inline constexpr auto read_stop = &uv_read_stop;
inline constexpr auto recv_buffer_size = &uv_recv_buffer_size;
inline constexpr auto resolve = &uv_getaddrinfo;
inline constexpr auto run = &uv_run;
inline constexpr auto send_buffer_size = &uv_send_buffer_size;
inline constexpr auto system_error = &uv_translate_sys_error;
inline constexpr auto tcp_bind = &uv_tcp_bind;
inline constexpr auto tcp_connect = &uv_tcp_connect;
inline constexpr auto tcp_getpeername = &uv_tcp_getpeername;
inline constexpr auto tcp_getsockname = &uv_tcp_getsockname;
inline constexpr auto tcp_init = &uv_tcp_init;
inline constexpr auto tcp_init_ex = &uv_tcp_init_ex;
inline constexpr auto tcp_nodelay = &uv_tcp_nodelay;
inline constexpr auto timer_init = &uv_timer_init;
inline constexpr auto timer_start = &uv_timer_start;
inline constexpr auto timer_stop = &uv_timer_stop;
inline constexpr auto try_write = &uv_try_write;
inline constexpr auto write = &uv_write;

} // namespace chtcp::detail::io
#endif
