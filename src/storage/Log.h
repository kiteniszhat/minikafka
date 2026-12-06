#pragma once

#include "protocol/Messages.h"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <shared_mutex>
#include <vector>

namespace minikafka::storage {

class Log {
public:
    explicit Log(std::filesystem::path path);

    protocol::Offset append(const protocol::Message& message);

    std::vector<protocol::Record> read(protocol::Offset from, std::uint64_t max_messages,
                                       protocol::Timestamp since) const;

    std::uint64_t size() const
    {
        const std::shared_lock lock(mutex_);
        return size_;
    }

    const std::filesystem::path& path() const noexcept { return path_; }

private:
    std::filesystem::path path_;
    std::uint64_t size_ = 0;
    std::ofstream out_;
    mutable std::shared_mutex mutex_;
};

}
