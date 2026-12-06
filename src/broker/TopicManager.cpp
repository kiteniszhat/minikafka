#include "broker/TopicManager.h"

#include <algorithm>
#include <cctype>
#include <mutex>
#include <stdexcept>
#include <utility>

namespace minikafka::broker {

namespace {

constexpr std::string_view kLogExtension = ".log";
constexpr std::size_t kMaxTopicNameLength = 100;

bool is_valid_name_char(char c)
{
    return std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '.' || c == '_' || c == '-';
}

}

TopicManager::TopicManager(std::filesystem::path data_dir) : data_dir_(std::move(data_dir))
{
    std::filesystem::create_directories(data_dir_);
    load_existing_topics();
    mutex_.lock();  // create the shared_mutex now, in one thread: see the comment in Log::Log
    mutex_.unlock();
}

bool TopicManager::create_topic(const std::string& name)
{
    if (!is_valid_name(name)) {
        throw std::invalid_argument("invalid topic name '" + name +
                                    "' (use 1-100 characters: letters, digits, '.', '_', '-')");
    }
    const std::unique_lock lock(mutex_);
    if (logs_.contains(name)) {
        return false;
    }
    logs_.try_emplace(name, path_for(name));
    return true;
}

storage::Log& TopicManager::get(const std::string& name)
{
    const std::shared_lock lock(mutex_);
    const auto it = logs_.find(name);
    if (it == logs_.end()) {
        throw std::runtime_error("topic '" + name + "' does not exist");
    }
    return it->second;
}

const storage::Log& TopicManager::get(const std::string& name) const
{
    const std::shared_lock lock(mutex_);
    const auto it = logs_.find(name);
    if (it == logs_.end()) {
        throw std::runtime_error("topic '" + name + "' does not exist");
    }
    return it->second;
}

std::vector<std::string> TopicManager::list_topics() const
{
    const std::shared_lock lock(mutex_);
    std::vector<std::string> names;
    names.reserve(logs_.size());
    for (const auto& [name, log] : logs_) {
        names.push_back(name);
    }
    return names;
}

bool TopicManager::is_valid_name(std::string_view name)
{
    return !name.empty() && name.size() <= kMaxTopicNameLength && name != "." && name != ".." &&
           std::all_of(name.begin(), name.end(), is_valid_name_char);
}

std::filesystem::path TopicManager::path_for(const std::string& name) const
{
    return data_dir_ / (name + std::string(kLogExtension));
}

void TopicManager::load_existing_topics()
{
    for (const auto& entry : std::filesystem::directory_iterator(data_dir_)) {
        const auto& path = entry.path();
        const std::string name = path.stem().string();
        if (entry.is_regular_file() && path.extension() == kLogExtension && is_valid_name(name)) {
            logs_.try_emplace(name, path);
        }
    }
}

}
