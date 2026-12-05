#include "client/Client.h"

#include <boost/asio/connect.hpp>

namespace minikafka::client {

namespace {

using boost::asio::ip::tcp;

tcp::socket connect_to(boost::asio::io_context& io_context, const std::string& host,
                       std::uint16_t port)
{
    try {
        tcp::resolver resolver(io_context);
        tcp::socket socket(io_context);
        boost::asio::connect(socket, resolver.resolve(host, std::to_string(port)));
        return socket;
    } catch (const boost::system::system_error& e) {
        throw std::runtime_error("cannot connect to broker at " + host + ":" +
                                 std::to_string(port) + " (" + e.code().message() +
                                 "). Is the broker running?");
    }
}

}

Client::Client(const std::string& host, std::uint16_t port)
    : socket_(connect_to(io_context_, host, port))
{
}

void Client::create_topic(const std::string& topic)
{
    send_request(protocol::CreateTopicRequest{topic});
}

protocol::Offset Client::produce(const std::string& topic, const protocol::Message& message)
{
    const auto response = send_request(protocol::ProduceRequest{topic, message});
    return protocol::Offset{protocol::get_uint(response, "offset")};
}

FetchResult Client::fetch(const std::string& topic, protocol::Offset offset,
                          std::uint64_t max_messages, protocol::Timestamp since)
{
    const auto response = send_request(protocol::FetchRequest{topic, offset, max_messages, since});
    return {response.at("records").get<std::vector<protocol::Record>>(),
            protocol::get_uint(response, "end_offset")};
}

std::vector<std::string> Client::list_topics()
{
    const auto response = send_request(protocol::ListTopicsRequest{});
    return response.at("topics").get<std::vector<std::string>>();
}

protocol::Json Client::send_request(const protocol::Json& request)
{
    protocol::Json response = exchange(request);
    if (!protocol::is_ok(response)) {
        throw BrokerError(response.value("error", "unknown error reported by the broker"));
    }
    return response;
}

protocol::Json Client::exchange(const protocol::Json& request)
{
    try {
        protocol::write_message(socket_, request);
        const auto line = protocol::read_line(socket_, buffer_);
        if (!line) {
            throw std::runtime_error("the broker closed the connection");
        }
        return protocol::parse(*line);
    } catch (const boost::system::system_error& e) {
        throw std::runtime_error("lost connection to the broker (" + e.code().message() + ")");
    }
}

}
