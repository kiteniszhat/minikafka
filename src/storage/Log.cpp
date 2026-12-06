#include "storage/Log.h"

#include <algorithm>
#include <chrono>
#include <iterator>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>

namespace minikafka::storage {

namespace {

std::uint64_t count_lines(const std::filesystem::path& path)
{
    std::ifstream in(path, std::ios::binary);
    return static_cast<std::uint64_t>(
        std::count(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>(), '\n'));
}

protocol::Record parse_record(const std::string& line, const std::filesystem::path& path,
                              protocol::Offset offset)
{
    try {
        protocol::Json json = protocol::parse(line);
        json["offset"] = offset.value;  // the offset is the line number, it is not stored
        return json.get<protocol::Record>();
    } catch (const std::exception& e) {
        throw std::runtime_error("corrupted message at offset " + std::to_string(offset.value) +
                                 " in " + path.string() + ": " + e.what());
    }
}

}

Log::Log(std::filesystem::path path)
    : path_(std::move(path)),
      size_(count_lines(path_)),
      out_(path_, std::ios::app | std::ios::binary)
{
    if (!out_) {
        throw std::runtime_error("cannot open log file " + path_.string());
    }
    // On Windows (MinGW/winpthreads) a shared_mutex is created on its first use, and when
    // several threads do that at once, some of them pass lock() without holding the lock.
    // Use it once here, while no other thread can see this Log yet. Harmless elsewhere.
    mutex_.lock();
    mutex_.unlock();
}

protocol::Offset Log::append(const protocol::Message& message)
{
    const std::unique_lock lock(mutex_);  // writer: waits until no one else reads or writes
    const auto now = std::chrono::floor<std::chrono::milliseconds>(std::chrono::system_clock::now());
    protocol::Json json = protocol::Record{protocol::Offset{size_}, now, message};
    json.erase("offset");
    out_ << protocol::serialize(json) << '\n';
    out_.flush();  // make the message visible to readers and persistent
    if (!out_) {
        throw std::runtime_error("cannot write to log file " + path_.string());
    }
    return protocol::Offset{size_++};
}

std::vector<protocol::Record> Log::read(protocol::Offset from, std::uint64_t max_messages,
                                        protocol::Timestamp since) const
{
    const std::shared_lock lock(mutex_);  // reader: other readers may run at the same time
    std::vector<protocol::Record> records;
    std::ifstream in(path_, std::ios::binary);
    if (!in) {
        throw std::runtime_error("cannot open log file " + path_.string());
    }

    std::string line;
    const protocol::Offset end{size_};
    for (protocol::Offset offset; offset < end && records.size() < max_messages; ++offset.value) {
        if (!std::getline(in, line)) {
            throw std::runtime_error("log file " + path_.string() + " is shorter than expected");
        }
        if (offset >= from) {
            protocol::Record record = parse_record(line, path_, offset);
            if (record.timestamp >= since) {
                records.push_back(std::move(record));
            }
        }
    }
    return records;
}

}
