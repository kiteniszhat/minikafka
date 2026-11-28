#include "storage/Log.h"

#include <algorithm>
#include <iterator>
#include <stdexcept>
#include <string>
#include <utility>

namespace minikafka::storage {

namespace {

// Number of complete lines ('\n'-terminated) in the file; 0 if it does not exist.
std::uint64_t count_lines(const std::filesystem::path& path)
{
    std::ifstream in(path, std::ios::binary);
    return static_cast<std::uint64_t>(
        std::count(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>(), '\n'));
}

protocol::Message parse_message(const std::string& line, const std::filesystem::path& path,
                                std::uint64_t offset)
{
    try {
        return protocol::parse(line).get<protocol::Message>();
    } catch (const std::exception& e) {
        throw std::runtime_error("corrupted message at offset " + std::to_string(offset) +
                                 " in " + path.string() + ": " + e.what());
    }
}

}  // namespace

Log::Log(std::filesystem::path path)
    : path_(std::move(path)),
      size_(count_lines(path_)),
      out_(path_, std::ios::app | std::ios::binary)
{
    if (!out_) {
        throw std::runtime_error("cannot open log file " + path_.string());
    }
}

std::uint64_t Log::append(const protocol::Message& message)
{
    out_ << protocol::serialize(protocol::Json(message)) << '\n';
    out_.flush();  // make the message visible to readers and persistent
    if (!out_) {
        throw std::runtime_error("cannot write to log file " + path_.string());
    }
    return size_++;
}

std::vector<protocol::Record> Log::read(std::uint64_t from, std::uint64_t max_messages) const
{
    std::vector<protocol::Record> records;
    std::ifstream in(path_, std::ios::binary);
    if (!in) {
        throw std::runtime_error("cannot open log file " + path_.string());
    }

    std::string line;
    for (std::uint64_t offset = 0; offset < size_ && records.size() < max_messages; ++offset) {
        if (!std::getline(in, line)) {
            throw std::runtime_error("log file " + path_.string() + " is shorter than expected");
        }
        if (offset >= from) {
            records.push_back({offset, parse_message(line, path_, offset)});
        }
    }
    return records;
}

}  // namespace minikafka::storage
