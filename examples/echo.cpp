#include <chtcp/chtcp.hpp>
#include <iostream>

// A TCP read may yield any nonempty prefix of the stream.
chtcp::Task<void> echo(chtcp::TcpStream peer) {
  for (;;) {
    auto block = co_await peer.read();
    if (!block || block->eof) co_return;
    if (co_await peer.write(std::string(block->view()))) co_return;
  }
}

int main() {
  chtcp::Context context;
  auto listener =
      context.listen("127.0.0.1", 0, [](chtcp::TcpStream peer) { (void)echo(std::move(peer)); });
  if (!listener) return 1;
  auto stream = context.connect("127.0.0.1", listener->port()).get();
  if (!stream) return 1;
  const std::string text = "Hello TCP";
  if (stream->write(text).get()) return 1;
  std::string reply;
  while (reply.size() < text.size()) {
    auto block = stream->read().get();
    if (!block || block->eof) return 1;
    reply.append(block->view());
  }
  std::cout << reply << '\n';
  return reply == text ? 0 : 1;
}
