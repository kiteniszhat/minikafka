
#include "broker/Server.h"

#include <boost/program_options.hpp>

#include <cstdint>
#include <exception>
#include <filesystem>
#include <iostream>
#include <optional>
#include <string>

namespace po = boost::program_options;

namespace {

constexpr int kExitError = 1;
constexpr int kExitUsage = 2;

struct BrokerOptions {
    std::uint16_t port = 9092;
    std::filesystem::path data_dir = "data";
};

po::options_description make_options_description()
{
    po::options_description options("Options");
    options.add_options()
        ("help,h", "show this help message and exit")
        ("port,p", po::value<int>()->default_value(9092), "TCP port to listen on (1-65535)")
        ("data-dir,d", po::value<std::string>()->default_value("data"),
         "directory with topic files (created if missing)");
    return options;
}

void print_help(const po::options_description& options)
{
    std::cout << "minikafka-broker - a very simplified Apache Kafka message broker.\n\n"
                 "Stores the messages of every topic in an append-only file\n"
                 "(<data-dir>/<topic>.log, one JSON message per line) and serves clients\n"
                 "over TCP, each connection in its own thread. Data survives a restart.\n\n"
                 "Usage:\n"
                 "  minikafka-broker [--port PORT] [--data-dir DIR]\n\n"
              << options
              << "\nExample:\n"
                 "  minikafka-broker --port 9092 --data-dir ./data\n"
                 "\nStop the broker with Ctrl+C.\n";
}

std::uint16_t to_port(int value)
{
    if (value < 1 || value > 65535) {
        throw po::error("--port must be between 1 and 65535, got " + std::to_string(value));
    }
    return static_cast<std::uint16_t>(value);
}

std::optional<BrokerOptions> parse_options(int argc, char* argv[])
{
    const auto description = make_options_description();
    po::variables_map vm;
    po::store(po::parse_command_line(argc, argv, description), vm);
    if (vm.contains("help")) {
        print_help(description);
        return std::nullopt;
    }
    po::notify(vm);
    return BrokerOptions{to_port(vm["port"].as<int>()), vm["data-dir"].as<std::string>()};
}

}

int main(int argc, char* argv[])
{
    try {
        const auto options = parse_options(argc, argv);
        if (!options) {
            return 0;
        }
        minikafka::broker::Server server(options->port, options->data_dir);
        std::cout << "minikafka broker listening on port " << server.port()
                  << ", data directory: " << std::filesystem::absolute(options->data_dir).string()
                  << ", topics: " << server.topics().list_topics().size() << std::endl;
        server.run();
    } catch (const po::error& e) {
        std::cerr << "error: " << e.what() << "\nTry 'minikafka-broker --help' for usage.\n";
        return kExitUsage;
    } catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << '\n';
        return kExitError;
    }
}
