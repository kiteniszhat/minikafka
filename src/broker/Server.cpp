#include "broker/Server.h"

#include <algorithm>
#include <iostream>
#include <stdexcept>
#include <utility>

namespace minikafka::broker {

namespace {

using boost::asio::ip::tcp;

constexpr std::uint64_t kMaxFetchMessages = 1000;

tcp::acceptor make_acceptor(boost::asio::io_context& io_context, std::uint16_t port)
{
    try {
        return tcp::acceptor(io_context, tcp::endpoint(tcp::v4(), port));
    } catch (const boost::system::system_error& e) {
        throw std::runtime_error("cannot listen on port " + std::to_string(port) + ": " +
                                 e.code().message());
    }
}

std::string describe_peer(const tcp::socket& socket)
{
    boost::system::error_code error;
    const auto endpoint = socket.remote_endpoint(error);
    if (error) {
        return "unknown";
    }
    return endpoint.address().to_string() + ":" + std::to_string(endpoint.port());
}

}

Server::Server(std::uint16_t port, std::filesystem::path data_dir)
    : topics_(std::move(data_dir)), acceptor_(make_acceptor(io_context_, port))
{
}

void Server::run()
{
    for (;;) {
        tcp::socket socket(io_context_);
        acceptor_.accept(socket);
        const std::string peer = describe_peer(socket);
        std::cout << "client connected: " << peer << std::endl;
        try {
            serve_client(socket);
        } catch (const boost::system::system_error& e) {
            std::cerr << "connection error (" << peer << "): " << e.code().message() << std::endl;
        }
        std::cout << "client disconnected: " << peer << std::endl;
    }
}

std::uint16_t Server::port() const
{
    return acceptor_.local_endpoint().port();
}

void Server::serve_client(tcp::socket& socket)
{
    boost::asio::streambuf buffer;
    while (const auto line = protocol::read_line(socket, buffer)) {
        protocol::write_message(socket, handle_line(*line));
    }
}

protocol::Json Server::handle_line(const std::string& line)
{
    try {
        return dispatch(protocol::parse(line));
    } catch (const std::exception& e) {
        return protocol::make_error_response(e.what());
    }
}

protocol::Json Server::dispatch(const protocol::Json& request)
{
    const std::string type = protocol::get_string(request, "type");

    if (type == "create_topic") {
        const std::string topic = protocol::get_string(request, "topic");
        if (!topics_.create_topic(topic)) {
            return protocol::make_error_response("topic '" + topic + "' already exists");
        }
        return protocol::make_ok_response();
    }
    if (type == "produce") {
        storage::Log& log = topics_.get(protocol::get_string(request, "topic"));
        const std::uint64_t offset = log.append(request.get<protocol::Message>());
        return protocol::make_ok_response({{"offset", offset}});
    }
    if (type == "fetch") {
        const storage::Log& log = topics_.get(protocol::get_string(request, "topic"));
        const std::uint64_t max = std::min(protocol::get_uint(request, "max"), kMaxFetchMessages);
        const auto records = log.read(protocol::get_uint(request, "offset"), max);
        return protocol::make_ok_response({{"records", records}, {"end_offset", log.size()}});
    }
    if (type == "list_topics") {
        return protocol::make_ok_response({{"topics", topics_.list_topics()}});
    }
    return protocol::make_error_response("unknown request type '" + type + "'");
}

}
