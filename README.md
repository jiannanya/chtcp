# chtcp

A C++20 TCP library with a shared event loop, coroutine tasks, owned receive
buffers, deadlines, IPv4/IPv6 listeners, DNS and optional OpenSSL 3 TLS.
The default build on Linux, macOS, FreeBSD and Windows requires CMake 3.25
and a C++20 compiler. It has no HTTP or third-party event loop dependency.

## Build and install

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
cmake --install build --config Release --prefix /path/to/install
```

### Choose an event loop

The native backend uses epoll on Linux, kqueue on macOS and FreeBSD,
and IOCP on Windows. It manages nonblocking sockets, timers and cross-thread
notifications. Background workers handle DNS and blocking jobs.

Use `-DCHTCP_BACKEND=libuv` for the compatibility backend with the libuv
CMake package. It is the default on platforms without a native backend.
Use separate build and install directories for different backends.
TLS is optional with either backend.

### Use the installed library

Configure a consuming project with the install prefix on `CMAKE_PREFIX_PATH`.

```cmake
find_package(chtcp CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE chtcp::chtcp)
```

Alternatively, use `add_subdirectory(path/to/chtcp)` followed by the same
link command. Tests and examples default to off when used as a subproject.

## TCP streams

```cpp
#include <chtcp/chtcp.hpp>

chtcp::Task<void> echo(chtcp::TcpStream peer) {
  for (;;) {
    auto bytes = co_await peer.read();
    if (!bytes || bytes->eof) co_return;
    if (co_await peer.write(std::string(bytes->view()))) co_return;
  }
}
```

See [examples/echo.cpp](examples/echo.cpp) for a complete server and client.

- `Context` owns one event loop thread. Copies share the loop. Streams and
  listeners keep the loop alive, even after the original context is destroyed.
- Listen on a numeric address and use port zero to let the OS assign a port.
  Accept callbacks run on the loop. Move each stream into its handler.
  Closing the listener leaves accepted connections alone. Keep captures
  alive through any in-flight callback.
- Tasks start immediately and support a single consumer. Use `co_await` or
  call `.get()` from a blocking thread outside the loop. Avoid blocking work
  in callbacks. A coroutine lambda must outlive its coroutine.
- Streams own their connection and close it on destruction. One read and
  one write may run at the same time. `write` takes ownership of a string.
  Each read returns an arbitrary byte range. Its view stays valid until the
  owning chunk releases the bytes. EOF is a successful chunk with `eof` set.
- A successful `Result<T>` contains a value. Call `.error()` on failure.
  A nonempty `ErrorInfo` from a write indicates failure. The default timeout
  is 30 seconds. Socket I/O timeouts close the connection. Call `close()`
  to cancel pending operations. Dropping a task leaves its operation running.

## TLS

Build with `-DCHTCP_ENABLE_TLS=ON`. Supply an OpenSSL 3 `SSL_CTX` and await
`start_tls_client(context, server_name)` or `start_tls_server(context)` before
application I/O. Configure client trust anchors and `SSL_VERIFY_PEER`, or
provide the server certificate and key. Keep the context alive through the
handshake. Check the returned error before using the stream.

The installed `chtcp/detail` headers implement the transport for protocol
adapters. Application code should use `<chtcp/chtcp.hpp>`.

## License

MIT. The initial transport and task implementation were extracted from
[chhttp](https://github.com/jiannanya/chhttp).
