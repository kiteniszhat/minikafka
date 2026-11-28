#pragma once

#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/streambuf.hpp>
#include <nlohmann/json.hpp>

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>

namespace minikafka::protocol {

using Json = nlohmann::json;

class ProtocolError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct Message {
    std::optional<std::string> key;
    std::string value;
};

struct Record {
    std::uint64_t offset = 0;
    Message message;
};

void to_json(Json& json, const Message& message);
void from_json(const Json& json, Message& message);
void to_json(Json& json, const Record& record);
void from_json(const Json& json, Record& record);

Json make_create_topic_request(const std::string& topic);
Json make_produce_request(const std::string& topic, const Message& message);
Json make_fetch_request(const std::string& topic, std::uint64_t offset, std::uint64_t max_messages);
Json make_list_topics_request();

Json make_ok_response(Json fields = Json::object());
Json make_error_response(const std::string& error);
bool is_ok(const Json& response);

std::string get_string(const Json& json, const std::string& field);
std::uint64_t get_uint(const Json& json, const std::string& field);

std::string serialize(const Json& json);
Json parse(const std::string& line);

void write_message(boost::asio::ip::tcp::socket& socket, const Json& json);
std::optional<std::string> read_line(boost::asio::ip::tcp::socket& socket,
                                     boost::asio::streambuf& buffer);

}
