#pragma once

#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/streambuf.hpp>
#include <nlohmann/json.hpp>

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>

// Protocol shared by the broker and the client.
// Every request and every response is one JSON object followed by '\n'.
namespace minikafka::protocol {

using Json = nlohmann::json;

// Thrown when a request or response does not follow the protocol.
class ProtocolError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// A single message: optional key and a value.
// The same JSON form {"key": ..., "value": ...} is used on the wire and in topic files.
struct Message {
    std::optional<std::string> key;
    std::string value;
};

// A message together with its offset (position) in the topic log.
struct Record {
    std::uint64_t offset = 0;
    Message message;
};

// Conversions used by nlohmann/json (found via argument-dependent lookup).
void to_json(Json& json, const Message& message);
void from_json(const Json& json, Message& message);
void to_json(Json& json, const Record& record);
void from_json(const Json& json, Record& record);

// --- Requests (built by the client) ---
Json make_create_topic_request(const std::string& topic);
Json make_produce_request(const std::string& topic, const Message& message);
Json make_fetch_request(const std::string& topic, std::uint64_t offset, std::uint64_t max_messages);
Json make_list_topics_request();

// --- Responses (built by the broker) ---
// {"status": "ok", ...fields}
Json make_ok_response(Json fields = Json::object());
// {"status": "error", "error": "<message>"}
Json make_error_response(const std::string& error);
bool is_ok(const Json& response);

// --- Field access; throws ProtocolError if the field is missing or has a wrong type ---
std::string get_string(const Json& json, const std::string& field);
std::uint64_t get_uint(const Json& json, const std::string& field);

// --- Line framing ---
// Compact one-line JSON text (without the trailing newline).
std::string serialize(const Json& json);
// Parses one line; throws ProtocolError if it is not a valid JSON object.
Json parse(const std::string& line);

// Sends a JSON object followed by '\n'.
void write_message(boost::asio::ip::tcp::socket& socket, const Json& json);
// Reads one line from the socket. Returns std::nullopt when the peer closed the connection.
std::optional<std::string> read_line(boost::asio::ip::tcp::socket& socket,
                                     boost::asio::streambuf& buffer);

}  // namespace minikafka::protocol
