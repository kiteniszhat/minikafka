#pragma once

#include "protocol/Messages.h"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <vector>

namespace minikafka::storage {

class Log {
public:
    explicit Log(std::filesystem::path path);

    std::uint64_t append(const protocol::Message& message);

    [[nodiscard]] std::vector<protocol::Record> read(std::uint64_t from,
                                                     std::uint64_t max_messages) const;

    [[nodiscard]] std::uint64_t size() const noexcept { return size_; }

    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

private:
    std::filesystem::path path_;
    std::uint64_t size_ = 0;
    std::ofstream out_;
};

}
