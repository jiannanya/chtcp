#pragma once
#include <chtcp/detail/native.hpp>

// Platform-specific polling and socket operations run on the owning loop.
// Only wake() can be called concurrently.
namespace chtcp::detail::io {
int init_poller(Loop *);
void destroy_poller(Loop *);
void wake(Loop *);
void poll(Loop *, int timeout);
void shutdown_socket(Socket *);
void finish_socket(Socket *);
void dispatch_posts(Loop *);
void queue_close(Handle *);
int socket_error();

// Keep unsent slices in the request. The suspended writer owns the bytes.
inline int consume(Write *write, std::size_t sent) {
  unsigned consumed = 0;
  while (consumed < write->count && sent >= write->buffers[consumed].len) {
    sent -= write->buffers[consumed++].len;
  }
  if (consumed == write->count) return 0;
  auto &first = write->buffers[consumed];
  first.base += sent;
  first.len -= sent;
  write->count -= consumed;
  for (unsigned i = 0; i < write->count; ++i) write->buffers[i] = write->buffers[consumed + i];
  return again;
}
} // namespace chtcp::detail::io
