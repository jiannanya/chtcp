#pragma once

#include <chtcp/read_chunk.hpp>
#include <chtcp/task.hpp>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <variant>

#ifdef CHTCP_HAS_TLS
#include <openssl/types.h>
#endif

namespace chtcp {

enum class Error {
  none,
  invalid_argument,
  resolve,
  connect,
  timeout,
  cancelled,
  read,
  write,
  tls_configuration,
  tls_handshake,
  tls_verification,
  internal
};

struct ErrorInfo {
  Error code{Error::none};
  std::string message;
  int system_code{};
  long tls_code{};
  explicit operator bool() const noexcept { return code != Error::none; }
};

template <class T> class [[nodiscard]] Result {
public:
  Result(T value) : result_(std::move(value)) {}
  Result(ErrorInfo error) : result_(std::move(error)) {}

  [[nodiscard]] bool has_value() const noexcept { return result_.index() == 0; }
  explicit operator bool() const noexcept { return has_value(); }
  T &value() & { return std::get<0>(result_); }
  const T &value() const & { return std::get<0>(result_); }
  T &&value() && { return std::get<0>(std::move(result_)); }
  T *operator->() { return &value(); }
  const T *operator->() const { return &value(); }
  T &operator*() { return value(); }
  const T &operator*() const { return value(); }
  const ErrorInfo &error() const { return std::get<1>(result_); }

private:
  std::variant<T, ErrorInfo> result_;
};

namespace detail {
class Runtime;
struct SocketState;
struct ListenerState;
} // namespace detail

using Timeout = std::chrono::milliseconds;
inline constexpr Timeout default_timeout{30000};

// One outstanding read and one outstanding write per stream. Closing a stream
// cancels pending I/O. Moving or destroying the handle requires exclusive access.
class TcpStream {
public:
  TcpStream() noexcept = default;
  TcpStream(TcpStream &&) noexcept = default;
  TcpStream &operator=(TcpStream &&) noexcept;
  ~TcpStream();

  [[nodiscard]] bool open() const noexcept;
  void close();
  Task<ErrorInfo> set_no_delay(bool enabled);
  // A successful read owns its bytes. EOF is a successful chunk with eof set.
  Task<Result<ReadChunk>> read(Timeout timeout = default_timeout);
  // The operation owns its payload, including across partial writes.
  Task<ErrorInfo> write(std::string bytes, Timeout timeout = default_timeout);

#ifdef CHTCP_HAS_TLS
  // Configure the SSL_CTX before use and keep it alive until completion.
  // Start TLS before any other I/O. A failed handshake closes the stream.
  Task<ErrorInfo> start_tls_client(SSL_CTX &context, std::string server_name,
                                   Timeout timeout = default_timeout);
  Task<ErrorInfo> start_tls_server(SSL_CTX &context, Timeout timeout = default_timeout);
#endif

private:
  friend class Context;
  explicit TcpStream(std::shared_ptr<detail::SocketState> socket) : socket_(std::move(socket)) {}
  std::shared_ptr<detail::SocketState> socket_;
};

class TcpListener {
public:
  TcpListener() noexcept = default;
  TcpListener(TcpListener &&) noexcept = default;
  TcpListener &operator=(TcpListener &&) noexcept;
  ~TcpListener();

  [[nodiscard]] std::uint16_t port() const noexcept;
  // Stop accepting new peers. Streams already handed to the caller stay open.
  void close();

private:
  friend class Context;
  explicit TcpListener(std::shared_ptr<detail::ListenerState> state) : state_(std::move(state)) {}
  std::shared_ptr<detail::ListenerState> state_;
};

// Copies share a single I/O loop. Streams and listeners retain their loop.
// Tasks start immediately. Never block the loop by calling get() from a handler.
class Context {
public:
  Context();
  [[nodiscard]] bool on_loop_thread() const noexcept;
  Task<Result<TcpStream>> connect(std::string host, std::uint16_t port,
                                  Timeout timeout = default_timeout) const;
  using AcceptHandler = std::function<void(TcpStream)>;
  Result<TcpListener> listen(std::string address, std::uint16_t port, AcceptHandler handler,
                             int backlog = 128, bool reuse_address = false) const;

private:
  std::shared_ptr<detail::Runtime> runtime_;
};

Task<void> sleep_for(Timeout duration);

} // namespace chtcp
