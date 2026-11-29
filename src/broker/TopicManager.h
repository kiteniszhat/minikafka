#pragma once

#include "storage/Log.h"

#include <filesystem>
#include <map>
#include <string>
#include <string_view>
#include <vector>

namespace minikafka::broker {

class TopicManager {
public:
    explicit TopicManager(std::filesystem::path data_dir);

    bool create_topic(const std::string& name);

    storage::Log& get(const std::string& name);
    const storage::Log& get(const std::string& name) const;

    std::vector<std::string> list_topics() const;

    const std::filesystem::path& data_dir() const noexcept { return data_dir_; }

    static bool is_valid_name(std::string_view name);

private:
    std::filesystem::path path_for(const std::string& name) const;
    void load_existing_topics();

    std::filesystem::path data_dir_;
    std::map<std::string, storage::Log> logs_;
};

}
