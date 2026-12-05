#pragma once

#include "protocol/Messages.h"

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/streambuf.hpp>

#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace minikafka::client {

class BrokerError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct FetchResult {
    std::vector<protocol::Record> records;
    std::uint64_t end_offset = 0;
};

class Client {
public:
    Client(const std::string& host, std::uint16_t port);

    void create_topic(const std::string& topic);
    protocol::Offset produce(const std::string& topic, const protocol::Message& message);
    FetchResult fetch(const std::string& topic, protocol::Offset offset,
                      std::uint64_t max_messages, protocol::Timestamp since);
    std::vector<std::string> list_topics();

private:
    protocol::Json send_request(const protocol::Json& request);
    protocol::Json exchange(const protocol::Json& request);

    boost::asio::io_context io_context_;
    boost::asio::ip::tcp::socket socket_;
    boost::asio::streambuf buffer_;
};

}
