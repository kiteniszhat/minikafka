#pragma once

#include "protocol/Messages.h"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <vector>

namespace minikafka::storage {

// Append-only log of one topic.
// Stored as a text file with one JSON message per line;
// the offset of a message is its 0-based line number.
class Log {
public:
    // Opens the log file, creating it if it does not exist yet.
    explicit Log(std::filesystem::path path);

    // Appends a message to the end of the file and returns its offset.
    std::uint64_t append(const protocol::Message& message);

    // Returns at most max_messages records starting at offset `from`.
    // Returns an empty vector if `from` is past the end of the log.
    [[nodiscard]] std::vector<protocol::Record> read(std::uint64_t from,
                                                     std::uint64_t max_messages) const;

    // Number of messages in the log, which is also the offset of the next message.
    [[nodiscard]] std::uint64_t size() const noexcept { return size_; }

    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

private:
    std::filesystem::path path_;
    std::uint64_t size_ = 0;
    std::ofstream out_;  // kept open for appending; closed automatically (RAII)
};

}  // namespace minikafka::storage
