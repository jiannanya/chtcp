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
} // namespace chtcp::detail::io
