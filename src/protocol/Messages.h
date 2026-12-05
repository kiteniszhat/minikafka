#pragma once

#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/streambuf.hpp>
#include <nlohmann/json.hpp>

#include <chrono>
#include <compare>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <variant>

namespace minikafka::protocol {

using Json = nlohmann::json;
using Timestamp = std::chrono::time_point<std::chrono::system_clock, std::chrono::milliseconds>;

class ProtocolError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct Offset {
    std::uint64_t value = 0;
    auto operator<=>(const Offset&) const = default;
};

struct Message {
    std::optional<std::string> key;
    std::string value;
};

struct Record {
    Offset offset{};
    Timestamp timestamp{};
    Message message;
};

struct CreateTopicRequest {
    std::string topic;
};

struct ProduceRequest {
    std::string topic;
    Message message;
};

struct FetchRequest {
    std::string topic;
    Offset offset{};
    std::uint64_t max = 0;
    Timestamp since{};
};

struct ListTopicsRequest {};

using Request = std::variant<CreateTopicRequest, ProduceRequest, FetchRequest, ListTopicsRequest>;

void to_json(Json& json, const Message& message);
void from_json(const Json& json, Message& message);
void to_json(Json& json, const Record& record);
void from_json(const Json& json, Record& record);

void to_json(Json& json, const CreateTopicRequest& request);
void to_json(Json& json, const ProduceRequest& request);
void to_json(Json& json, const FetchRequest& request);
void to_json(Json& json, const ListTopicsRequest& request);
Request parse_request(const Json& json);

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
