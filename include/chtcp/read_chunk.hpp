#pragma once

#include <cstddef>
#include <cstring>
#include <memory>
#include <string_view>
#include <utility>

namespace chtcp {

// A received byte range that owns its storage. The transport hands over the
// block the kernel filled, so consumers that only view the bytes pay no
// payload copy and the bytes stay valid after the read callback returns.
class ReadChunk {
public:
  ReadChunk() = default;
  struct Release {
    void operator()(char *bytes) const noexcept;
  };
  using Storage = std::unique_ptr<char[], Release>;
  ReadChunk(Storage storage, std::size_t size) : storage_(std::move(storage)), size_(size) {}
  ReadChunk(ReadChunk &&) noexcept = default;
  ReadChunk &operator=(ReadChunk &&) noexcept = default;
  ReadChunk(const ReadChunk &) = delete;
  ReadChunk &operator=(const ReadChunk &) = delete;

  // The transport reached end of stream, so no storage is involved.
  [[nodiscard]] static ReadChunk closed() {
    ReadChunk chunk;
    chunk.eof = true;
    return chunk;
  }
  // Copies a borrowed range into owned storage; used where the transport
  // cannot hand its own block over (TLS decrypts into a stack buffer).
  [[nodiscard]] static ReadChunk copy_of(std::string_view bytes) {
    ReadChunk chunk;
    if (!bytes.empty()) {
      chunk.storage_.reset(new char[bytes.size()]);
      std::memcpy(chunk.storage_.get(), bytes.data(), bytes.size());
    }
    chunk.size_ = bytes.size();
    return chunk;
  }

  [[nodiscard]] std::string_view view() const noexcept {
    return std::string_view(storage_.get(), size_);
  }
  [[nodiscard]] std::size_t size() const noexcept { return size_; }
  [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
  [[nodiscard]] const char *data() const noexcept { return storage_.get(); }

  // Return false if the bytes must be copied before suspending.
  [[nodiscard]] bool retain() noexcept;
  bool eof{false};

private:
  Storage storage_;
  std::size_t size_{0};
};

} // namespace chtcp
