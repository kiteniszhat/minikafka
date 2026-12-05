#include "broker/Server.h"

#include <algorithm>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <syncstream>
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
        std::erase_if(clients_, [](const Client& c) { return c.done.load(); });  // join finished ones
        Client& client = clients_.emplace_back();
        client.thread = std::jthread([this, &client, socket = std::move(socket)]() mutable {
            const std::string peer = describe_peer(socket);
            std::osyncstream(std::cout) << "client connected: " << peer << std::endl;
            try {
                serve_client(socket);
            } catch (const boost::system::system_error& e) {
                std::osyncstream(std::cerr) << "connection error (" << peer
                                            << "): " << e.code().message() << std::endl;
            }
            std::osyncstream(std::cout) << "client disconnected: " << peer << std::endl;
            client.done = true;
        });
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
        const protocol::Request request = protocol::parse_request(protocol::parse(line));
        const std::scoped_lock lock(mutex_);
        return std::visit([this](const auto& r) { return dispatch(r); }, request);
    } catch (const std::exception& e) {
        return protocol::make_error_response(e.what());
    }
}

protocol::Json Server::dispatch(const protocol::CreateTopicRequest& request)
{
    if (!topics_.create_topic(request.topic)) {
        return protocol::make_error_response("topic '" + request.topic + "' already exists");
    }
    return protocol::make_ok_response();
}

protocol::Json Server::dispatch(const protocol::ProduceRequest& request)
{
    const protocol::Offset offset = topics_.get(request.topic).append(request.message);
    return protocol::make_ok_response({{"offset", offset.value}});
}

protocol::Json Server::dispatch(const protocol::FetchRequest& request)
{
    const storage::Log& log = topics_.get(request.topic);
    const auto records =
        log.read(request.offset, std::min(request.max, kMaxFetchMessages), request.since);
    return protocol::make_ok_response({{"records", records}, {"end_offset", log.size()}});
}

protocol::Json Server::dispatch(const protocol::ListTopicsRequest&)
{
    return protocol::make_ok_response({{"topics", topics_.list_topics()}});
}

}
