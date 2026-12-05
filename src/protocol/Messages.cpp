#include "protocol/Messages.h"

#include <boost/asio/read_until.hpp>
#include <boost/asio/write.hpp>

#include <istream>

namespace minikafka::protocol {

namespace {

// Milliseconds since 1970; a missing field counts as 0.
Timestamp get_timestamp(const Json& json, const std::string& field)
{
    return Timestamp{std::chrono::milliseconds{json.value(field, std::int64_t{0})}};
}

}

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
    json["offset"] = record.offset.value;
    json["timestamp"] = record.timestamp.time_since_epoch().count();
}

void from_json(const Json& json, Record& record)
{
    record.offset = Offset{get_uint(json, "offset")};
    record.timestamp = get_timestamp(json, "timestamp");
    record.message = json.get<Message>();
}


void to_json(Json& json, const CreateTopicRequest& request)
{
    json = {{"type", "create_topic"}, {"topic", request.topic}};
}

void to_json(Json& json, const ProduceRequest& request)
{
    json = request.message;
    json["type"] = "produce";
    json["topic"] = request.topic;
}

void to_json(Json& json, const FetchRequest& request)
{
    json = {{"type", "fetch"}, {"topic", request.topic}, {"offset", request.offset.value},
            {"max", request.max}, {"since", request.since.time_since_epoch().count()}};
}

void to_json(Json& json, const ListTopicsRequest&)
{
    json = {{"type", "list_topics"}};
}

Request parse_request(const Json& json)
{
    const std::string type = get_string(json, "type");
    if (type == "create_topic") {
        return CreateTopicRequest{get_string(json, "topic")};
    }
    if (type == "produce") {
        return ProduceRequest{get_string(json, "topic"), json.get<Message>()};
    }
    if (type == "fetch") {
        return FetchRequest{get_string(json, "topic"), Offset{get_uint(json, "offset")},
                            get_uint(json, "max"), get_timestamp(json, "since")};
    }
    if (type == "list_topics") {
        return ListTopicsRequest{};
    }
    throw ProtocolError("unknown request type '" + type + "'");
}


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


std::string serialize(const Json& json)
{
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
        line.pop_back();
    }
    return line;
}

}
