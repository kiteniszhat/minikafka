#include "broker/Server.h"
#include "client/Client.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <latch>
#include <list>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

namespace {

using minikafka::broker::Server;
using minikafka::client::Client;
using minikafka::protocol::Message;
using minikafka::protocol::Offset;
using minikafka::protocol::Timestamp;

constexpr const char* kHost = "127.0.0.1";

struct RunningBroker {
    explicit RunningBroker(const std::filesystem::path& data_dir) : server(0, data_dir) {}
    ~RunningBroker() { server.stop(); }  

    Server server;
    std::jthread thread{[this] { server.run(); }};
};

TEST(BrokerTest, ConcurrentProducersGetUniqueOffsets)
{
    constexpr int kProducers = 8;
    constexpr int kMessages = 100;
    const auto data_dir = std::filesystem::temp_directory_path() / "minikafka-broker-test";
    std::filesystem::remove_all(data_dir);
    {
        RunningBroker broker(data_dir);
        const std::uint16_t port = broker.server.port();
        Client(kHost, port).create_topic("t");

        std::list<Client> clients;  
        for (int p = 0; p < kProducers; ++p) {
            clients.emplace_back(kHost, port);
        }

        // offsets[p][i]: the offset the broker returned for message i of producer p
        std::vector<std::vector<std::uint64_t>> offsets(kProducers);
        std::latch start(kProducers);
        {
            std::vector<std::jthread> producers;
            int p = 0;
            for (Client& client : clients) {
                producers.emplace_back([&client, &offsets, &start, p] {
                    start.arrive_and_wait();  // all producers send their first message together
                    try {
                        for (int i = 0; i < kMessages; ++i) {
                            const Message message{std::to_string(p), std::to_string(i)};
                            offsets[p].push_back(client.produce("t", message).value);
                        }
                    } catch (const std::exception& e) {
                        ADD_FAILURE() << "producer " << p << ": " << e.what();
                    }
                });
                ++p;
            }
        }  // the producers are joined here

        // No offset was given twice and none was skipped: together they are 0, 1, ..., 799.
        std::vector<std::uint64_t> all;
        for (const auto& own : offsets) {
            all.insert(all.end(), own.begin(), own.end());
        }
        std::ranges::sort(all);
        std::vector<std::uint64_t> expected(kProducers * kMessages);
        std::iota(expected.begin(), expected.end(), std::uint64_t{0});
        EXPECT_EQ(all, expected);

        // Every message is stored exactly once, at the offset its producer was told.
        const auto stored = Client(kHost, port).fetch("t", Offset{0}, 1000, Timestamp{}).records;
        ASSERT_EQ(stored.size(), expected.size());
        for (const auto& record : stored) {
            const int p = std::stoi(record.message.key.value());
            const int i = std::stoi(record.message.value);
            ASSERT_EQ(offsets.at(p).at(i), record.offset.value)
                << "message " << i << " of producer " << p;
        }
    }
    std::filesystem::remove_all(data_dir);
}

}
