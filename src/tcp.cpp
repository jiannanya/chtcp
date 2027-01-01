#include <chtcp/chtcp.hpp>
#include <chtcp/detail/transport_impl.hpp>

namespace chtcp::detail {

struct SocketState {
  bool needs_cleanup(bool secure) const { return secure; }
  void trim() {}
#ifdef CHTCP_HAS_TLS
  bool handshaking{};
#endif
};

struct SocketPolicy {
  using Error = chtcp::Error;
  using ErrorInfo = chtcp::ErrorInfo;
  template <class T> using Task = chtcp::Task<T>;
  template <class T> using Result = chtcp::Result<T>;
  using State = SocketState;
  struct Activity {};
  struct Index {};
  struct Framing {
    unsigned gather(io::Buffer *buffers, std::string_view data, std::string_view tail,
                    std::size_t offset) const {
      return write_buffers(buffers, data, tail, offset);
    }
  };
};
using Socket = Transport<SocketPolicy>::Connection;
using SocketWrite = Transport<SocketPolicy>::WriteAwaiter;

struct ListenerState {
  std::shared_ptr<Transport<SocketPolicy>::Listener> listener;
  std::atomic_bool closed{};
};

static auto get_socket(const std::shared_ptr<SocketState> &state) {
  return std::static_pointer_cast<Socket>(state);
}

static ErrorInfo closed() { return {Error::cancelled, "Stream is closed"}; }

#ifdef CHTCP_HAS_TLS
static Task<ErrorInfo> start_tls(std::shared_ptr<Socket> socket, SSL_CTX &context, bool server,
                                 std::string name, Timeout timeout) {
  if (!socket) co_return closed();
  co_await resume_on(*socket->runtime_);
  if (!socket->open()) co_return closed();
  if (socket->secure() || socket->pending_read_ || socket->pending_write_)
    co_return ErrorInfo{Error::tls_configuration, "Stream is in use"};
  if (!server && (name.empty() || name.find('\0') != std::string::npos))
    co_return ErrorInfo{Error::invalid_argument, "Invalid TLS peer name"};
  if (!server && !(SSL_CTX_get_verify_mode(&context) & SSL_VERIFY_PEER))
    co_return ErrorInfo{Error::tls_configuration, "Client context must verify the peer"};
  socket->handshaking = true;
  auto error = socket->enable_tls(&context, server, name);
  if (!error) error = co_await socket->handshake(timeout);
  socket->handshaking = false;
  if (error) socket->close();
  co_return error;
}
#endif

} // namespace chtcp::detail

namespace chtcp {

Context::Context() : runtime_(detail::Runtime::create()) {}

bool Context::on_loop_thread() const noexcept { return runtime_->on_loop_thread(); }

Task<Result<TcpStream>> Context::connect(std::string host, std::uint16_t port,
                                         Timeout timeout) const {
  if (host.empty() || host.find('\0') != std::string::npos || !port)
    co_return ErrorInfo{Error::invalid_argument, "Invalid TCP endpoint"};
  auto connected = co_await detail::Socket::connect(runtime_, std::move(host), port, timeout);
  if (!connected) co_return connected.error();
  co_return TcpStream(std::move(*connected));
}

Result<TcpListener> Context::listen(std::string address, std::uint16_t port, AcceptHandler handler,
                                    int backlog, bool reuse_address) const {
  if (!handler || backlog < 1 || address.find('\0') != std::string::npos)
    return ErrorInfo{Error::invalid_argument, "Invalid listener options"};
  auto state = std::make_shared<detail::ListenerState>();
  auto result = detail::Transport<detail::SocketPolicy>::Listener::create(
      runtime_, std::move(address), port, backlog,
      [handler = std::move(handler)](auto socket) {
        // A throwing application handler must not unwind through the poller.
        try {
          handler(TcpStream(std::move(socket)));
        } catch (...) {
          // The unclaimed stream closes during unwinding.
        }
      },
      reuse_address);
  if (!result) return result.error();
  state->listener = std::move(*result);
  return TcpListener(std::move(state));
}

TcpListener::~TcpListener() { close(); }

TcpListener &TcpListener::operator=(TcpListener &&other) noexcept {
  if (&other != this) {
    close();
    state_ = std::move(other.state_);
  }
  return *this;
}

std::uint16_t TcpListener::port() const noexcept { return state_ ? state_->listener->port() : 0; }

void TcpListener::close() {
  if (state_ && !state_->closed.exchange(true)) state_->listener->close();
}

TcpStream::~TcpStream() { close(); }

TcpStream &TcpStream::operator=(TcpStream &&other) noexcept {
  if (&other != this) {
    close();
    socket_ = std::move(other.socket_);
  }
  return *this;
}

bool TcpStream::open() const noexcept {
  return socket_ && static_cast<detail::Socket &>(*socket_).open();
}

void TcpStream::close() {
  if (open()) detail::get_socket(socket_)->close();
}

Task<ErrorInfo> TcpStream::set_no_delay(bool enabled) {
  auto socket = detail::get_socket(socket_);
  if (!socket) co_return detail::closed();
  co_await detail::resume_on(*socket->runtime_);
  if (!socket->open()) co_return detail::closed();
  co_return socket->set_no_delay(enabled);
}

Task<Result<ReadChunk>> TcpStream::read(Timeout timeout) {
  auto socket = detail::get_socket(socket_);
  if (!socket) co_return detail::closed();
  co_await detail::resume_on(*socket->runtime_);
  if (!socket->open()) co_return detail::closed();
#ifdef CHTCP_HAS_TLS
  if (socket->handshaking) co_return ErrorInfo{Error::read, "TLS handshake in progress"};
  if (socket->secure()) {
    if (socket->pending_read_)
      co_return ErrorInfo{Error::read, "Concurrent reads are not supported"};
    co_return co_await socket->start_read(timeout, false);
  }
#endif
  // The public task already owns a frame. Suspend it directly on the
  // transport instead of allocating another task for a plain socket read.
  detail::Socket::PendingRead pending{std::move(socket), timeout, {}};
  co_return co_await pending;
}

Task<ErrorInfo> TcpStream::write(std::string bytes, Timeout timeout) {
  auto socket = detail::get_socket(socket_);
  if (!socket) co_return detail::closed();
  co_await detail::resume_on(*socket->runtime_);
  if (!socket->open()) co_return detail::closed();
#ifdef CHTCP_HAS_TLS
  if (socket->handshaking) co_return ErrorInfo{Error::write, "TLS handshake in progress"};
  if (socket->secure()) {
    if (socket->pending_write_)
      co_return ErrorInfo{Error::write, "Concurrent writes are not supported"};
    co_return co_await socket->start_write(bytes, timeout);
  }
#endif
  if (bytes.empty()) co_return ErrorInfo{};
  // bytes belongs to this coroutine until the completion (or cancellation).
  co_return co_await detail::SocketWrite{socket.get(), bytes, timeout};
}

#ifdef CHTCP_HAS_TLS
Task<ErrorInfo> TcpStream::start_tls_client(SSL_CTX &context, std::string name, Timeout timeout) {
  return detail::start_tls(detail::get_socket(socket_), context, false, std::move(name), timeout);
}

Task<ErrorInfo> TcpStream::start_tls_server(SSL_CTX &context, Timeout timeout) {
  return detail::start_tls(detail::get_socket(socket_), context, true, {}, timeout);
}
#endif

Task<void> sleep_for(Timeout duration) { co_await detail::SleepAwaiter{duration}; }

} // namespace chtcp
