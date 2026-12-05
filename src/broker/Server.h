#pragma once

#include "broker/TopicManager.h"
#include "protocol/Messages.h"

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <list>
#include <mutex>
#include <string>
#include <thread>

namespace minikafka::broker {

class Server {
public:
    Server(std::uint16_t port, std::filesystem::path data_dir);

    void run();

    std::uint16_t port() const;
    const TopicManager& topics() const noexcept { return topics_; }

private:
    void serve_client(boost::asio::ip::tcp::socket& socket);

    protocol::Json handle_line(const std::string& line);

    protocol::Json dispatch(const protocol::CreateTopicRequest& request);
    protocol::Json dispatch(const protocol::ProduceRequest& request);
    protocol::Json dispatch(const protocol::FetchRequest& request);
    protocol::Json dispatch(const protocol::ListTopicsRequest& request);

    TopicManager topics_;
    boost::asio::io_context io_context_;
    boost::asio::ip::tcp::acceptor acceptor_;

    struct Client {
        std::atomic<bool> done = false;  // set by the client's thread as its last step
        std::jthread thread;
    };

    std::mutex mutex_;           // one request at a time touches the topics
    std::list<Client> clients_;  // last: joined before the rest is destroyed; list: never moves
};

}
