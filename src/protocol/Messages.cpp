#include "protocol/Messages.h"

#include <boost/asio/read_until.hpp>
#include <boost/asio/write.hpp>

#include <istream>

namespace minikafka::protocol {

// --- Message / Record <-> JSON ---

void to_json(Json& json, const Message& message)
{
    json = Json{{"key", message.key ? Json(*message.key) : Json(nullptr)},
                {"value", message.value}};
}

void from_json(const Json& json, Message& message)
{
    message.value = get_string(json, "value");
    message.key.reset();
    if (json.contains("key") && !json.at("key").is_null()) {
        message.key = get_string(json, "key");
    }
}

void to_json(Json& json, const Record& record)
{
    json = record.message;
    json["offset"] = record.offset;
}

void from_json(const Json& json, Record& record)
{
    record.offset = get_uint(json, "offset");
    record.message = json.get<Message>();
}

// --- Requests ---

Json make_create_topic_request(const std::string& topic)
{
    return {{"type", "create_topic"}, {"topic", topic}};
}

Json make_produce_request(const std::string& topic, const Message& message)
{
    Json request = message;
    request["type"] = "produce";
    request["topic"] = topic;
    return request;
}

Json make_fetch_request(const std::string& topic, std::uint64_t offset, std::uint64_t max_messages)
{
    return {{"type", "fetch"}, {"topic", topic}, {"offset", offset}, {"max", max_messages}};
}

Json make_list_topics_request()
{
    return {{"type", "list_topics"}};
}

// --- Responses ---

Json make_ok_response(Json fields)
{
    fields["status"] = "ok";
    return fields;
}

Json make_error_response(const std::string& error)
{
    return {{"status", "error"}, {"error", error}};
}

bool is_ok(const Json& response)
{
    return response.is_object() && response.value("status", "") == "ok";
}

// --- Field access ---

std::string get_string(const Json& json, const std::string& field)
{
    const auto it = json.find(field);
    if (it == json.end() || !it->is_string()) {
        throw ProtocolError("missing or invalid string field '" + field + "'");
    }
    return it->get<std::string>();
}

std::uint64_t get_uint(const Json& json, const std::string& field)
{
    const auto it = json.find(field);
    if (it == json.end() || !it->is_number_unsigned()) {
        throw ProtocolError("missing or invalid non-negative integer field '" + field + "'");
    }
    return it->get<std::uint64_t>();
}

// --- Line framing ---

std::string serialize(const Json& json)
{
    // Invalid UTF-8 is replaced instead of throwing, so any input can be stored.
    return json.dump(-1, ' ', false, Json::error_handler_t::replace);
}

Json parse(const std::string& line)
{
    Json json = Json::parse(line, nullptr, /*allow_exceptions=*/false);
    if (!json.is_object()) {
        throw ProtocolError("expected a JSON object, got: " + line);
    }
    return json;
}

void write_message(boost::asio::ip::tcp::socket& socket, const Json& json)
{
    const std::string line = serialize(json) + '\n';
    boost::asio::write(socket, boost::asio::buffer(line));
}

std::optional<std::string> read_line(boost::asio::ip::tcp::socket& socket,
                                     boost::asio::streambuf& buffer)
{
    boost::system::error_code error;
    boost::asio::read_until(socket, buffer, '\n', error);
    if (error == boost::asio::error::eof) {
        return std::nullopt;
    }
    if (error) {
        throw boost::system::system_error(error);
    }

    std::istream stream(&buffer);
    std::string line;
    std::getline(stream, line);
    if (!line.empty() && line.back() == '\r') {
        line.pop_back();  // tolerate CRLF line endings (e.g. from telnet)
    }
    return line;
}

}  // namespace minikafka::protocol
