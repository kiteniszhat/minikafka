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

    [[nodiscard]] storage::Log& get(const std::string& name);
    [[nodiscard]] const storage::Log& get(const std::string& name) const;

    [[nodiscard]] std::vector<std::string> list_topics() const;

    [[nodiscard]] const std::filesystem::path& data_dir() const noexcept { return data_dir_; }

    [[nodiscard]] static bool is_valid_name(std::string_view name);

private:
    [[nodiscard]] std::filesystem::path path_for(const std::string& name) const;
    void load_existing_topics();

    std::filesystem::path data_dir_;
    std::map<std::string, storage::Log> logs_;
};

}
