#pragma once

#include <chtcp/detail/runtime.hpp>

#ifdef CHTCP_HAS_TLS
#include <openssl/ssl.h>
#endif

#include <algorithm>
#include <array>
#include <limits>
#include <optional>
#include <variant>

namespace chtcp::detail {

enum class WriteProbe { complete, deferred, incomplete };
constexpr unsigned write_budget = 64;
constexpr unsigned write_cost(std::size_t size) { return size > 16 * 1024 ? 16 : 1; }

inline io::Buffer write_buffer(std::string_view bytes) noexcept {
  io::Buffer buffer;
  buffer.base = const_cast<char *>(bytes.data());
  buffer.len = static_cast<decltype(buffer.len)>(bytes.size());
  return buffer;
}

// io::try_write reports a byte count across both buffers. Rebuild the
// unsent range even when the partial write ended inside the second buffer.
inline unsigned write_buffers(io::Buffer *buffers, std::string_view head, std::string_view body,
                              std::size_t offset) {
  if (offset >= head.size() && !body.empty()) {
    buffers[0] = write_buffer(body.substr(offset - head.size()));
    return 1;
  }
  buffers[0] = write_buffer(head.substr(offset));
  if (body.empty()) return 1;
  buffers[1] = write_buffer(body);
  return 2;
}

// Bind the application's coroutine and result types at compile time. A socket
// and its protocol state share one allocation without a virtual dispatch.
template <class Policy> struct Transport {
  using ErrorInfo = typename Policy::ErrorInfo;
  using Error = typename Policy::Error;
  template <class T> using Result = typename Policy::template Result<T>;
  template <class T> using Task = typename Policy::template Task<T>;

  // An empty awaiter represents a completed, successful operation.
  struct ErrorAwaiter : Task<ErrorInfo>::Awaiter {
    using Base = typename Task<ErrorInfo>::Awaiter;
    ErrorAwaiter() = default;
    ErrorAwaiter(Task<ErrorInfo> pending) : Base(std::move(pending).operator co_await()) {}
    ErrorInfo await_resume() { return this->frame ? Base::await_resume() : ErrorInfo{}; }
  };

  struct WriteAwaiter;

  class Connection : public std::enable_shared_from_this<Connection>, public Policy::State {
  public:
    using std::enable_shared_from_this<Connection>::shared_from_this;
    using ReadChunk = chtcp::ReadChunk;
    static Task<Result<std::shared_ptr<Connection>>>
    connect(std::shared_ptr<Runtime> runtime, std::string host, std::uint16_t port,
            std::chrono::milliseconds timeout,
            std::function<void(const std::shared_ptr<Connection> &)> on_created = {});
    static std::shared_ptr<Connection> accept(std::shared_ptr<Runtime> runtime,
                                              io::Stream *listener);

    ~Connection();
    Connection(const Connection &) = delete;
    Connection &operator=(const Connection &) = delete;

#ifdef CHTCP_HAS_TLS
    ErrorInfo enable_tls(SSL_CTX *context, bool server, std::string_view server_name = {});
    Task<ErrorInfo> handshake(std::chrono::milliseconds timeout);
#endif

    Task<Result<ReadChunk>> read(std::chrono::milliseconds timeout, bool short_lived = false,
                                 const std::function<bool()> *cancelled = nullptr);
    // A complete TLS record already in the input BIO can be returned in
    // place. A read that needs I/O keeps its Task, including any record
    // that must wait for an outgoing TLS flush before delivery.
    struct ReadAttempt : Task<Result<ReadChunk>>::Awaiter {
      using Base = typename Task<Result<ReadChunk>>::Awaiter;
      ReadAttempt(Task<Result<ReadChunk>> pending) : Base(std::move(pending).operator co_await()) {}
      ReadAttempt(ReadChunk chunk) : ready(std::move(chunk)) {}
      Result<ReadChunk> await_resume() {
        if (this->frame) return Base::await_resume();
        return std::move(ready);
      }
      ReadChunk ready;
    };
    Task<ErrorInfo> write(std::string data, std::chrono::milliseconds timeout);
    // Caller keeps the bytes alive and immutable until this task completes.
    Task<ErrorInfo> write_buffered(std::string_view data, std::chrono::milliseconds timeout);
    using BufferedWrite = ErrorAwaiter;
    // Normally the caller owns the plaintext until await_resume. A transient
    // buffer needs to stay valid only until start_write returns.
    enum class Lifetime { borrowed, transient };
    BufferedWrite start_write(std::string_view data, std::chrono::milliseconds timeout,
                              Lifetime lifetime = Lifetime::borrowed);
    struct TlsWriteResult {
      int error;
      long code;
    };
    template <class Bytes>
    Task<ErrorInfo> write_impl(Bytes data, std::chrono::milliseconds timeout,
                               std::optional<TlsWriteResult> submitted = std::nullopt);
    ErrorInfo set_no_delay(bool enabled);
    void close();
    [[nodiscard]] bool open() const noexcept;
    [[nodiscard]] bool secure() const noexcept;
    [[nodiscard]] bool on_loop_thread() const noexcept { return runtime_->on_loop_thread(); }
    [[nodiscard]] std::string remote_address() const;
    [[nodiscard]] std::uint16_t remote_port() const noexcept;
    [[nodiscard]] std::shared_ptr<Runtime> runtime() const { return runtime_; }

  public: // Internal transport implementation; not exposed by the public API.
    explicit Connection(std::shared_ptr<Runtime> runtime);
    int initialize_on_loop();
    bool sole_socket() const noexcept { return runtime_->sole_socket(); }
    struct PendingRead {
      std::shared_ptr<Connection> connection;
      std::chrono::milliseconds timeout;
      std::coroutine_handle<> continuation;
      Result<ReadChunk> *completion{nullptr};
      bool short_lived{false};
      bool concurrent{false};
      bool retain_plaintext{false}; // the consumer may keep decrypted bytes across a wait
      int start_error{0};

      bool await_ready() const noexcept { return false; }
      bool await_suspend(std::coroutine_handle<> handle);
      bool start();
      Result<ReadChunk> await_resume();
    };

    // The first await obtains any missing transport input. Its result is
    // either ready plaintext or a task for a partial record or TLS flush.
    struct RecordInput {
      RecordInput(Task<Result<ReadChunk>> task)
          : state(std::in_place_type<ReadAttempt>, std::move(task)) {}
      RecordInput(ReadAttempt attempt) : state(std::move(attempt)) {}
      RecordInput(PendingRead pending) : state(std::move(pending)) {}
      std::variant<ReadAttempt, PendingRead> state;
      bool await_ready() const noexcept { return std::holds_alternative<ReadAttempt>(state); }
      bool await_suspend(std::coroutine_handle<> handle) {
        return std::get<PendingRead>(state).await_suspend(handle);
      }
      ReadAttempt await_resume();
    };

    static RecordInput read_input(const std::shared_ptr<Connection> &socket,
                                  std::chrono::milliseconds timeout, bool short_lived) {
#ifdef CHTCP_HAS_TLS
      if (socket->ssl_) return socket->read_encrypted(timeout, short_lived);
#endif
      return PendingRead{socket, timeout, {}, nullptr, short_lived};
    }
    ReadAttempt start_read(std::chrono::milliseconds timeout, bool short_lived,
                           const std::function<bool()> *cancelled = nullptr);
#ifdef CHTCP_HAS_TLS
    RecordInput read_encrypted(std::chrono::milliseconds timeout, bool short_lived);
#endif

    // Synchronous consumers return their input block before resuming the caller.
    template <class Consumer> struct ImmediateRead : PendingRead {
      Consumer consume;
      const std::function<bool()> *cancelled;

      bool await_ready() const { return cancelled && *cancelled && (*cancelled)(); }
      bool await_suspend(std::coroutine_handle<> handle) {
        this->short_lived = true;
        return PendingRead::await_suspend(handle);
      }

      // Return false on EOF. Preserve a socket timeout
      // even if the request was cancelled while waiting for it.
      Result<bool> await_resume() {
        if (this->completion && !*this->completion &&
            this->completion->error().code == Error::timeout)
          return this->completion->error();
        // Skipping await_suspend means cancellation was already requested.
        if (!this->short_lived || (cancelled && *cancelled && (*cancelled)()))
          return ErrorInfo{Error::cancelled, "Request cancelled"};
        auto result = PendingRead::await_resume();
        if (!result) return result.error();
        if (result->eof) return false;
        return consume(result->view());
      }
    };

    template <class Consumer>
    auto read_immediate(std::chrono::milliseconds timeout, Consumer consume,
                        const std::function<bool()> *cancelled = nullptr) {
      return ImmediateRead<Consumer>{
          {shared_from_this(), timeout, {}}, std::move(consume), cancelled};
    }

    template <class Buffer>
    auto read_into(Buffer &buffer, std::chrono::milliseconds timeout,
                   const std::function<bool()> *cancelled = nullptr) {
      return read_immediate(
          timeout,
          [&buffer](std::string_view bytes) {
            buffer.append_view(bytes);
            return true;
          },
          cancelled);
    }

    struct PendingConnect;

    static Task<Result<ReadChunk>> failed_read(ErrorInfo error);
    Task<Result<ReadChunk>> raw_read(std::chrono::milliseconds timeout, bool short_lived = false);
    void close_on_loop();
    void close_handles();
    void finish_connect(Result<std::shared_ptr<Connection>> result);
    void finish_read(Result<ReadChunk> result);

    static void allocate(io::Handle *, std::size_t, io::Buffer *);
    static void read_callback(io::Stream *, std::ptrdiff_t, const io::Buffer *);
    static void write_callback(io::Write *, int);
    static void close_callback(io::Handle *);
    static void read_timeout(io::Timer *);
    static void write_timeout(io::Timer *);

    void schedule_idle_cleanup();
    void cancel_idle_cleanup();

    std::shared_ptr<Runtime> runtime_;
    std::shared_ptr<Connection> self_keep_;
    io::Socket tcp_{};
    io::Timer read_timer_{};
    io::Timer write_timer_{};
    bool tcp_initialized_{false};
    bool read_timer_initialized_{false};
    bool write_timer_initialized_{false};
    bool closing_{false};
    std::atomic_bool open_{false};
    [[no_unique_address]] typename Policy::Activity activity{};
    bool cleanup_scheduled_{false};
#ifdef CHTCP_HAS_TLS
    bool tls_server_{false};
#endif
    [[no_unique_address]] typename Policy::Index index{};
    std::shared_ptr<PendingConnect> pending_connect_;
    PendingRead *pending_read_{nullptr};
    WriteAwaiter *pending_write_{nullptr};
    std::string remote_address_;
    std::uint16_t remote_port_{0};
    // Small writes yield after 64 successes to let the loop run timers and I/O.
    std::uint16_t immediate_writes_{0};
    int closing_handles_{0};

#ifdef CHTCP_HAS_TLS
    static constexpr std::size_t tls_scratch_size = tls_record_size;
    SSL *ssl_{nullptr};
    Task<Result<ReadChunk>> read_next(std::chrono::milliseconds timeout, bool short_lived,
                                      const std::function<bool()> *cancelled, ReadChunk chunk,
                                      int ssl_error);
    auto read_tls_input(std::chrono::milliseconds timeout, Error phase);
    TlsWriteResult submit_tls(std::string_view &input);
    // On complete submission the caller must immediately continue the
    // message with start_write. A partial submission owns its own retry.
    BufferedWrite stage_tls_record(std::string_view data, std::chrono::milliseconds timeout);
    bool try_flush_tls(ErrorInfo &error, bool &skip_probe, bool staging = false);
    Task<ErrorInfo> flush_tls(std::chrono::milliseconds timeout, bool skip_probe = false);
#endif
  };
  // A pending write only needs a reason and the I/O status. Build a
  // full ErrorInfo with a diagnostic string only when the caller needs it.
  struct WriteStatus {
    enum Failure { none, closed, busy, start_failed, failed, timeout, cancelled };
    Failure failure{none};
    int status{0};

    explicit operator bool() const noexcept { return failure != none; }
    ErrorInfo error() const;
  };

  struct WriteAwaiter {
    // A queued TLS fallback already owns the unsent suffix, starting at zero.
    // Otherwise the offset remains unset until the synchronous probe runs.
    static constexpr auto unprobed = (std::numeric_limits<std::size_t>::max)();

    WriteAwaiter(Connection *value_connection, std::string_view value_data,
                 std::chrono::milliseconds value_timeout, bool skip_probe = false)
        : connection(value_connection), data(value_data), timeout(value_timeout),
          offset(skip_probe ? 0 : unprobed) {}

    WriteAwaiter(Connection *connection, std::string_view head, std::string_view body,
                 std::chrono::milliseconds timeout, std::size_t sent = unprobed)
        : WriteAwaiter(connection, head, timeout) {
      tail = body;
      offset = sent;
    }

    // The coroutine owns the bytes and this state until the write callback,
    // including when closing the socket cancels a queued write.
    Connection *connection;
    std::string_view data;
    std::string_view tail;
    std::shared_ptr<Connection> owner;
    std::chrono::milliseconds timeout;
    std::unique_ptr<io::Write> request;
    std::coroutine_handle<> continuation;
    WriteStatus result;
    std::size_t offset;

    [[no_unique_address]] typename Policy::Framing framing{};

    // Bound immediate writes so other connections and timers can run.
    static constexpr std::size_t chunk_threshold = 16 * 1024;
    static constexpr std::size_t probe_payload = 256 * 1024;
    static constexpr std::size_t probe_limit = probe_payload + 512;
    bool await_ready();
    bool await_suspend(std::coroutine_handle<> handle);
    bool start(io::Write *submission = nullptr);
    int submit(io::Write *submission);
    ErrorInfo await_resume() const { return result ? result.error() : ErrorInfo{}; }
  };

  class Listener : public std::enable_shared_from_this<Listener> {
  public:
    using std::enable_shared_from_this<Listener>::shared_from_this;
    using AcceptCallback = std::function<void(std::shared_ptr<Connection>)>;

    static Result<std::shared_ptr<Listener>> create(std::shared_ptr<Runtime> runtime,
                                                    std::string host, std::uint16_t port,
                                                    int backlog, AcceptCallback callback,
                                                    bool reuse_address);
    ~Listener();
    void close();
    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }

  private:
    explicit Listener(std::shared_ptr<Runtime> runtime);
    static void connection_callback(io::Stream *, int);
    static void close_callback(io::Handle *);

    std::shared_ptr<Runtime> runtime_;
    std::shared_ptr<Listener> self_keep_;
    io::Socket tcp_{};
    AcceptCallback callback_;
    std::uint16_t port_{0};
    bool initialized_{false};
    bool closing_{false};
  };

  static WriteProbe try_buffers(Connection &, io::Buffer *, unsigned count, std::size_t size,
                                unsigned cost, std::size_t &offset, WriteStatus &);
  static WriteProbe probe_tcp_write(Connection &, std::string_view, std::size_t &, WriteStatus &,
                                    std::string_view tail = {}, std::string_view suffix = {});

private:
  struct ConnectAwaiter;
  template <class Address> static auto literal_connect(const Address &address);
  static std::shared_ptr<typename Connection::PendingConnect>
  prepare_connect(const std::string &host, std::uint16_t port);
  static void start_tcp_connect(typename Connection::PendingConnect *);
#ifdef CHTCP_HAS_TLS
  static Result<bool> feed_tls(SSL *, std::string_view, Error);
  template <class Attempt>
  static Attempt read_record(Connection &, std::chrono::milliseconds, bool,
                             const std::function<bool()> *);
  static Task<ErrorInfo> failed_write(ErrorInfo);
#endif
};

} // namespace chtcp::detail
