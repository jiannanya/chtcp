#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstddef>
#include <cerrno>
#include <limits>
#include <mutex>
#include <vector>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#include <mswsock.h>
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace chtcp::detail::io {

struct Loop;
struct Socket;
struct Timer;
struct Write;
struct Async;
struct Connect;
using Stream = Socket;

#ifdef _WIN32
using Descriptor = HANDLE;
using NativeSocket = SOCKET;
constexpr auto invalid = INVALID_SOCKET;
constexpr int again = -WSAEWOULDBLOCK;
constexpr int timed_out = -WSAETIMEDOUT;
#else
using Descriptor = int;
using NativeSocket = int;
constexpr int invalid = -1;
constexpr int again = -EAGAIN;
constexpr int timed_out = -ETIMEDOUT;
#endif
constexpr int eof = -4095;
constexpr int not_supported = -4094;
constexpr int run_default = 0;
inline constexpr std::size_t read_block_size = 32 * 1024;

struct Buffer {
  char *base;
  std::size_t len;
};

enum class Kind : unsigned char { socket, listener, timer, async };

struct Handle {
  void *data{};
  Loop *loop{};
  Handle *next_close{};
  void (*on_close)(Handle *){};
  Kind kind{};
  bool closing{};
};

// A socket owns its deadlines and keeps the loop alive while they are
// armed. Only independent timers need an additional closeable handle.
struct Deadline {
  void *data{};
  void (*callback)(Deadline *){};
  std::uint64_t deadline{};
  std::size_t position{SIZE_MAX};
};

struct Timer : Handle {
  Deadline alarm{};
  void (*callback)(Timer *){};
};

struct Async : Handle {
  void (*callback)(Async *){};
  Async *next{};
  bool posted{};
};

struct Connect {
  void *data{};
  void (*callback)(Connect *, int){};
};

struct Write {
#ifdef _WIN32
  OVERLAPPED output{};
#endif
  void *data{};
  void (*callback)(Write *, int){};
  std::array<Buffer, 3> buffers;
  unsigned count{};
};

struct Socket : Handle {
  NativeSocket fd{invalid};
#ifndef _WIN32
  unsigned char watching{};
  bool queued{};
#ifdef __linux__
  bool short_read{};
#endif
#endif
  Connect *connect{};
  Write *write{};
  void (*allocate)(Handle *, std::size_t, Buffer *){};
  void (*receive)(Stream *, std::ptrdiff_t, const Buffer *){};
#ifdef _WIN32
  // A socket is a listener, a connecting client or a connected stream.
  // These three roles never need concurrent input operations.
  OVERLAPPED input{};
  bool reading{};
  std::uint8_t read_slot{}; // one-based, zero selects a readiness notification
  bool short_write{};
  unsigned outstanding{};
#else
  Socket *next_ready{};
#endif
};

// Only a listening socket reserves space for an incoming peer. Accept
// completion hands the descriptor and address to the callback together.
struct Server : Socket {
  NativeSocket accepted{invalid};
  void (*listen)(Server *, int){};
  Deadline retry{this};
#ifdef _WIN32
  static constexpr DWORD space = sizeof(sockaddr_storage) + 16;
  alignas(sockaddr_storage) char addresses[2 * space]{};
  LPFN_ACCEPTEX accept_ex{};
  LPFN_GETACCEPTEXSOCKADDRS get_addresses{};
  int family{};
#else
  sockaddr_storage address{};
#endif
};

struct Work {
  void *data{};
  void (*execute)(Work *){};
  void (*complete)(Work *, int){};
  Async done{};
  Work *next{};
};

struct Lookup {
  void *data{};
  Work work;
  void (*complete)(Lookup *, int, addrinfo *){};
  const char *host{};
  const char *service{};
  addrinfo hints{};
  addrinfo *addresses{};
  std::atomic_bool cancelled{};
  int result{};
};

struct Loop {
  std::uint64_t clock{};
  std::vector<Deadline *> timers;
  Handle *closing{};
  unsigned handles{};
  std::mutex mutex;
  Async *posted{};
  Async *last_posted{};
#ifdef _WIN32
  HANDLE port{};
#else
  int poller{-1};
  int wake{-1};
  Socket *ready{};
  Socket *last_ready{};
#endif
};

inline Handle *handle(Handle *h) { return h; }
inline Stream *stream(Socket *s) { return s; }
inline bool is_closing(const Handle *h) { return h->closing; }
inline std::uint64_t now(const Loop *loop) { return loop->clock; }
inline int system_error(int code) { return -code; }
const char *message(int status);
const char *resolve_message(int status);

int loop_init(Loop *);
void loop_close(Loop *);
void run(Loop *, int);
void close(Handle *, void (*)(Handle *));
int async_init(Loop *, Async *, void (*)(Async *));
void async_send(Async *);
void arm(Loop *, Deadline *, void (*)(Deadline *), std::uint64_t delay);
void disarm(Loop *, Deadline *);
int timer_init(Loop *, Timer *);
int timer_start(Timer *, void (*)(Timer *), std::uint64_t, unsigned);
void timer_stop(Timer *);

int queue_work(Loop *, Work *, void (*)(Work *), void (*)(Work *, int));
int resolve(Loop *, Lookup *, void (*)(Lookup *, int, addrinfo *), const char *, const char *,
            const addrinfo *);
inline void cancel(Lookup *request) { request->cancelled.store(true); }
inline void free_addresses(addrinfo *addresses) { freeaddrinfo(addresses); }

int parse_ip(int family, const char *text, void *output);
int ip4_addr(const char *, int, sockaddr_in *);
int ip6_addr(const char *, int, sockaddr_in6 *);
void ip4_name(const sockaddr_in *, char *, std::size_t);
void ip6_name(const sockaddr_in6 *, char *, std::size_t);

int tcp_init(Loop *, Socket *);
int tcp_init_ex(Loop *, Socket *, int family);
int tcp_connect(Connect *, Socket *, const sockaddr *, void (*)(Connect *, int));
int tcp_bind(Socket *, const sockaddr *, unsigned);
int listen(Server *, int, void (*)(Server *, int));
int accept(Server *, Stream *, sockaddr_storage &peer);
int tcp_getsockname(Socket *, sockaddr *, int *);
int tcp_nodelay(Socket *, int);
int descriptor(const Handle *, Descriptor *);
int send_buffer_size(Handle *, int *);
int recv_buffer_size(Handle *, int *);

std::size_t queued_bytes(Stream *);
int read_start(Stream *, void (*)(Handle *, std::size_t, Buffer *),
               void (*)(Stream *, std::ptrdiff_t, const Buffer *));
void read_stop(Stream *);
int try_write(Stream *, const Buffer *, unsigned);
int write(Write *, Stream *, const Buffer *, unsigned, void (*)(Write *, int));

} // namespace chtcp::detail::io
