#include <chtcp/chtcp.hpp>
#include <chtcp/detail/runtime.hpp>
#ifdef CHTCP_HAS_TLS
#include <openssl/ssl.h>
#include <openssl/rsa.h>
#endif
#include <future>
#include <iostream>
#include <vector>

using namespace std::chrono_literals;
using namespace chtcp;

static void require(bool condition, const char *message) {
  if (!condition) throw std::runtime_error(message);
}

struct Pair {
  TcpStream client, server;
};

static Pair make_pair(bool resolve = false) {
  Context ctx;
  auto accepted = std::make_shared<std::promise<TcpStream>>();
  auto listener = ctx.listen("127.0.0.1", 0,
                             [accepted](TcpStream peer) { accepted->set_value(std::move(peer)); });
  require(listener && listener->port(), "listen on ephemeral port");
  auto client = ctx.connect(resolve ? "localhost" : "127.0.0.1", listener->port(), 3s).get();
  require(client && client->open(), "connect");
  auto peer = accepted->get_future().get();
  // The stream pair now outlives both the listener and the Context.
  return {std::move(*client), std::move(peer)};
}

static Task<std::string> receive(TcpStream &stream, std::size_t size) {
  std::string data;
  while (data.size() < size) {
    auto chunk = co_await stream.read(3s);
    require(chunk && !chunk->eof && !chunk->empty(), "unexpected read failure");
    if (data.empty()) co_await chtcp::sleep_for(1ms);
    data.append(chunk->view());
  }
  co_return data;
}

static void ipv6_echo() {
  Context context;
  auto accepted = std::make_shared<std::promise<TcpStream>>();
  auto listener = context.listen("::1", 0, [accepted](TcpStream peer) {
    accepted->set_value(std::move(peer));
  });
  if (!listener) {
    std::cout << "IPv6 loopback unavailable, skipping IPv6 exchange\n";
    return;
  }
  auto client = context.connect("::1", listener->port(), 3s).get();
  require(client.has_value(), "IPv6 connection");
  auto peer = accepted->get_future().get();
  auto reading = peer.read(3s);
  require(!client->write("v6").get(), "IPv6 write");
  auto read = reading.get();
  require(read && read->view() == "v6", "IPv6 exchange");
}

static void exchange() {
  auto pair = make_pair(true);
  require(!pair.client.set_no_delay(true).get(), "TCP_NODELAY");
  std::string data(4 * 1024 * 1024, '\0');
  for (std::size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i * 17);
  auto write = pair.client.write(data, 5s);
  auto reverse = pair.server.write("reply");
  auto reply = receive(pair.client, 5);
  auto received = receive(pair.server, data.size());
  require(!write.get() && !reverse.get(), "duplex writes");
  require(received.get() == data && reply.get() == "reply", "preserve all bytes");
  auto reading = pair.client.read();
  pair.server.close();
  auto eof = reading.get();
  require(eof && eof->eof, "orderly EOF");
}

static void retained_chunks() {
  auto pair = make_pair();
  std::vector<ReadChunk> chunks;
  // Keep the first receive block in use while subsequent reads must own
  // their storage independently. TCP cannot coalesce the one-byte writes.
  for (unsigned i = 0; i < 64; ++i) {
    // Exercise both orders when a stream of short reads rearms the poller.
    auto send = [&] {
      return pair.client.write(std::string(1, static_cast<char>(i))).get();
    };
    if (i % 2) require(!send(), "queue byte before rearming");
    auto reading = pair.server.read(3s);
    if (!(i % 2)) require(!send(), "send retained byte");
    auto chunk = reading.get();
    require(chunk && chunk->size() == 1, "read retained byte");
    chunks.push_back(std::move(*chunk));
  }
  for (auto size : {511, 512, 1, 513, 1, 128 * 1024 + 7, 1}) {
    require(!pair.server.write("?").get(), "request a reply");
    auto request = pair.client.read(3s).get();
    require(request && request->view() == "?", "receive request before reply");
    std::string body(size, '\0');
    for (int i = 0; i < size; ++i) body[i] = static_cast<char>(i * 17 + size);
    auto receiving = receive(pair.server, body.size());
    require(!pair.client.write(body).get() && receiving.get() == body, "read after retained bytes");
  }
  pair.client.close();
  auto ended = pair.server.read(3s).get();
  require(ended && ended->eof, "EOF while holding chunks");
  pair.server.close();
  for (unsigned i = 0; i < chunks.size(); ++i)
    require(chunks[i].view().front() == static_cast<char>(i), "chunk survives reuse and close");
}

static void timeouts_and_close() {
  auto pair = make_pair();
  auto slow = pair.client.read(50ms);
  auto conflict = pair.client.read().get();
  require(!conflict && conflict.error().code == Error::read, "reject overlapping reads");
  auto timeout = slow.get();
  require(!timeout && timeout.error().code == Error::timeout, "read timeout");

  for (int i = 0; i < 32; ++i) {
    auto p = make_pair();
    if (i % 2) {
      require(!p.client.write("x").get(), "prime short read");
      auto first = p.server.read(2s).get();
      require(first && first->view() == "x", "arm the next read after a short message");
      require(!p.server.write("ack").get(), "send before cancelling a reply");
    }
    auto reading = p.server.read(2s);
    p.server.close();
    p.server.close();
    auto cancelled = reading.get();
    require(!cancelled && cancelled.error().code == Error::cancelled, "read cancelled");
    require(!p.server.open() && p.server.write("late").get().code == Error::cancelled,
            "write after close");
  }
  auto p = make_pair();
  auto pending = p.client.write(std::string(16 * 1024 * 1024, 'x'), 5s);
  p.client.close();
  require(pending.get().code == Error::cancelled, "cancel backpressured write");
}

// Resume on the I/O loop after a read. This makes the close happen just
// after submission, before the loop can dispatch any write completion.
static Task<void> cancel_on_loop(TcpStream &sender) {
  auto signal = co_await sender.read(3s);
  require(signal && signal->view() == "x", "cancellation signal");
  auto writing = sender.write(std::string(4 * 1024 * 1024, 'x'), 5s);
  require(!writing.ready(), "large write must queue");
  sender.close();
  auto error = co_await std::move(writing);
  require(error.code == Error::cancelled, "close after write submission");
}

static void cancel_immediate_writes() {
  for (int i = 0; i < 8; ++i) {
    auto pair = make_pair();
    auto cancelling = cancel_on_loop(pair.client);
    require(!pair.server.write("x").get(), "signal sender");
    cancelling.get();
  }
}

static void many_clients() {
  Context ctx;
  auto count = std::make_shared<std::atomic<unsigned>>(0);
  auto listener = ctx.listen("127.0.0.1", 0, [count, ctx](TcpStream stream) {
    if (ctx.on_loop_thread() && stream.open()) ++*count;
  });
  require(listener.has_value(), "listen");
  auto duplicate = ctx.listen("127.0.0.1", listener->port(), [](TcpStream) {});
  require(!duplicate, "reject duplicate listener");
  std::vector<Task<Result<TcpStream>>> attempts;
  for (unsigned i = 0; i < 64; ++i)
    attempts.emplace_back(ctx.connect("127.0.0.1", listener->port()));
  for (auto &task : attempts) {
    auto client = task.get();
    require(client.has_value(), "concurrent connect");
    auto result = client->read(3s).get();
    require(result && result->eof, "automatic peer shutdown");
  }
  require(*count == 64, "listener callback count");
  listener->close();
  auto failed = ctx.connect("127.0.0.1", listener->port(), 3s).get();
  require(!failed && failed.error().code == Error::connect, "closed listener");
  require(!ctx.connect("", 1234).get(), "reject invalid endpoint");
  require(!ctx.listen("invalid", 0, [](TcpStream) {}), "reject invalid address");
}

#ifdef CHTCP_HAS_TLS
static void tls_exchange() {
  std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> client(SSL_CTX_new(TLS_client_method()),
                                                           SSL_CTX_free);
  std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> server(SSL_CTX_new(TLS_server_method()),
                                                           SSL_CTX_free);
  std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(EVP_RSA_gen(2048), EVP_PKEY_free);
  std::unique_ptr<X509, decltype(&X509_free)> cert(X509_new(), X509_free);
  require(client && server && key && cert, "create test identity");
  auto *name = X509_get_subject_name(cert.get());
  require(X509_set_version(cert.get(), 2) &&
              ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1) &&
              X509_gmtime_adj(X509_getm_notBefore(cert.get()), -60) &&
              X509_gmtime_adj(X509_getm_notAfter(cert.get()), 3600) &&
              X509_set_pubkey(cert.get(), key.get()) &&
              X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC,
                                         reinterpret_cast<const unsigned char *>("localhost"), -1,
                                         -1, 0) &&
              X509_set_issuer_name(cert.get(), name) &&
              X509_sign(cert.get(), key.get(), EVP_sha256()) > 0,
          "self-signed test identity");
  require(SSL_CTX_use_certificate(server.get(), cert.get()) &&
              SSL_CTX_use_PrivateKey(server.get(), key.get()) &&
              X509_STORE_add_cert(SSL_CTX_get_cert_store(client.get()), cert.get()),
          "set up TLS");
  SSL_CTX_set_verify(client.get(), SSL_VERIFY_PEER, nullptr);
  auto pair = make_pair();
  auto accepting = pair.server.start_tls_server(*server, 3s);
  auto connected = pair.client.start_tls_client(*client, "localhost", 3s).get();
  require(!connected && !accepting.get(), "verified TLS handshake");
  std::string body(130000, 'a');
  auto reader = receive(pair.server, body.size());
  require(!pair.client.write(body).get() && reader.get() == body, "TLS data");
  auto waiting = pair.server.read(3s);
  auto conflict = pair.server.read(3s).get();
  require(!conflict && conflict.error().code == Error::read, "reject concurrent TLS read");
  require(!pair.client.write("ok").get(), "write after concurrent TLS read");
  auto delivered = waiting.get();
  require(delivered && delivered->view() == "ok", "preserve pending TLS read");
  auto wrong = make_pair();
  auto rejected = wrong.server.start_tls_server(*server, 3s);
  auto failure = wrong.client.start_tls_client(*client, "wrong.example", 3s).get();
  require(failure.code == Error::tls_verification && !wrong.client.open(), "peer mismatch");
  (void)rejected.get();
}
#endif

static void deadline_mix() {
  Context ctx;
  auto peers = std::make_shared<std::vector<TcpStream>>();
  auto done = std::make_shared<std::promise<void>>();
  auto listener = ctx.listen("127.0.0.1", 0, [done, peers](TcpStream peer) {
    peers->push_back(std::move(peer));
    if (peers->size() == 48) done->set_value();
  });
  require(listener.has_value(), "listen for deadline test");
  std::vector<TcpStream> clients;
  for (int n = 0; n < 48; ++n)
    clients.push_back(ctx.connect("127.0.0.1", listener->port()).get().value());
  require(done->get_future().wait_for(5s) == std::future_status::ready, "all peers accepted");
  listener->close();
  std::vector<Task<Result<ReadChunk>>> reads;
  for (int n = 0; n < 48; ++n)
    reads.emplace_back(clients[n].read(n % 3 ? 5s : 200ms + 1ms * ((n * 13) % 31)));
  for (int n = 47; n >= 0; --n) {
    if (n % 3 == 1) clients[n].close();
    if (n % 3 == 2) require(!(*peers)[n].write("a").get(), "peer send");
  }
  for (int n = 0; n < 48; ++n) {
    auto result = reads[n].get();
    if (n % 3 == 2)
      require(result && result->view() == "a", "read before deadline");
    else
      require(!result && result.error().code == (n % 3 ? Error::cancelled : Error::timeout),
              "cancel or expire exactly once");
  }
}

static void close_during_accept() {
  Context ctx;
  auto listener = std::make_shared<TcpListener>();
  auto accepted = std::make_shared<std::promise<TcpStream>>();
  auto result =
      ctx.listen("127.0.0.1", 0, [weak = std::weak_ptr(listener), accepted](TcpStream peer) {
        if (auto owner = weak.lock()) owner->close();
        accepted->set_value(std::move(peer));
      });
  require(result.has_value(), "listen for single peer");
  *listener = std::move(*result);
  auto client = ctx.connect("127.0.0.1", listener->port()).get();
  require(client.has_value(), "single connection");
  auto peer = accepted->get_future().get();
  auto reading = peer.read(3s);
  require(!client->write("x").get(), "write after listener closes");
  auto data = reading.get();
  require(data && data->view() == "x", "accepted socket survives listener close");
}

static Task<void> expired_stream(TcpStream &stream) {
  auto read = co_await stream.read(30ms);
  require(!read && read.error().code == Error::timeout, "read deadline");
  require(!stream.open(), "timeout closes before resuming the reader");
  auto late = co_await stream.write("too late");
  require(late.code == Error::cancelled, "reject reentrant write after timeout");
}

static void overlapping_deadlines() {
  auto pair = make_pair();
  expired_stream(pair.client).get();

  // Both deadlines belong to one socket. Firing either must unlink the
  // other before releasing the connection, even with a send in flight.
  for (const bool read_first : {true, false}) {
    auto blocked = make_pair();
    auto writing = blocked.client.write(std::string(16 * 1024 * 1024, 'w'),
                                        read_first ? 5s : 100ms);
    auto reading = blocked.client.read(read_first ? 100ms : 5s);
    auto result = reading.get();
    require(!result && result.error().code == (read_first ? Error::timeout : Error::cancelled),
            "read and write deadlines are independent");
    require(writing.get().code == (read_first ? Error::cancelled : Error::timeout),
            "opposite deadline cancels blocked write");
    require(!blocked.client.open(), "expired duplex stream");
  }
}

static Task<void> detached_sleep(TcpStream &stream, std::shared_ptr<std::promise<bool>> done) {
  auto input = co_await stream.read(3s);
  co_await chtcp::sleep_for(5ms);
  done->set_value(input && input->view() == "x");
}

static void concurrent_submissions() {
  auto pair = make_pair();
  std::vector<std::future<void>> producers;
  for (int i = 0; i < 6; ++i) {
    producers.push_back(std::async(std::launch::async, [&] {
      for (int batch = 0; batch < 16; ++batch) {
        std::vector<Task<ErrorInfo>> options;
        for (int n = 0; n < 16; ++n) options.push_back(pair.client.set_no_delay(true));
        for (auto &op : options) require(!op.get(), "concurrent post");
      }
    }));
  }
  for (auto &producer : producers) producer.get();
  auto done = std::make_shared<std::promise<bool>>();
  auto resumed = done->get_future();
  (void)detached_sleep(pair.server, done);
  require(!pair.client.write("x").get(), "trigger abandoned timer");
  require(resumed.wait_for(3s) == std::future_status::ready && resumed.get(),
          "a discarded task still owns its pending timer");
}

static void shutdown_from_callback() {
  namespace io = chtcp::detail::io;
  for (unsigned round = 0; round < 8; ++round) {
    auto runtime = chtcp::detail::Runtime::create();
    std::promise<void> requested;
    auto ready = requested.get_future();
    std::atomic_bool closed{false};
    io::Timer timer{};
    runtime->post([&] {
      io::timer_init(runtime->loop(), &timer);
      timer.data = &closed;
      io::timer_start(&timer, [](io::Timer *pending) {
        io::close(io::handle(pending), [](io::Handle *handle) {
          *static_cast<std::atomic_bool *>(handle->data) = true;
        });
      }, 5, 0);
      runtime->stop();
      requested.set_value();
    });
    ready.get();
    auto other = std::async(std::launch::async, [&] {
      runtime->stop();
      return closed.load();
    });
    runtime->stop();
    require(closed && other.get(), "all stop callers must wait for the last close callback");
  }
}

static void blocked_write_timeout() {
  auto pair = make_pair();
  auto error = pair.client.write(std::string(16 * 1024 * 1024, 'p'), 60ms).get();
  require(static_cast<bool>(error), "blocked write unexpectedly completed");
  if (error.code != Error::timeout)
    throw std::runtime_error("write deadline: " + error.message + " (" +
                             std::to_string(error.system_code) + ")");
  require(!pair.client.open(), "timed-out writer must close");
}

int main() try {
#ifdef CHTCP_HAS_TLS
  tls_exchange();
#endif
  exchange();
  retained_chunks();
  ipv6_echo();
  many_clients();
  close_during_accept();
  deadline_mix();
  overlapping_deadlines();
  concurrent_submissions();
  shutdown_from_callback();
  blocked_write_timeout();
  timeouts_and_close();
  cancel_immediate_writes();
  std::cout << "TCP loopback tests passed\n";
} catch (const std::exception &error) {
  std::cerr << error.what() << '\n';
  return 1;
}
