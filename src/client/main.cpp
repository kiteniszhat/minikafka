#include "client/Client.h"

#include <boost/program_options.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <format>
#include <iostream>
#include <limits>
#include <optional>
#include <string>
#include <vector>

namespace po = boost::program_options;

namespace {

constexpr int kExitError = 1;
constexpr int kExitUsage = 2;

struct ClientOptions {
    std::string command;
    std::string host;
    std::uint16_t port = 9092;
    std::string topic;
    std::optional<std::string> key;
    std::uint64_t from = 0;
    std::optional<std::uint64_t> max;
    minikafka::protocol::Timestamp since{};
};

po::options_description make_options_description()
{
    po::options_description options("Options");
    options.add_options()
        ("help,h", "show this help message and exit")
        ("host", po::value<std::string>()->default_value("127.0.0.1"), "broker host")
        ("port,p", po::value<int>()->default_value(9092), "broker port (1-65535)")
        ("topic,t", po::value<std::string>(), "topic name")
        ("key,k", po::value<std::string>(), "message key (produce only)")
        ("from,f", po::value<long long>(), "first offset to read, default 0 (consume only)")
        ("max,m", po::value<long long>(), "max messages to read, default all (consume only)")
        ("since,s", po::value<long long>(), "only messages from the last S seconds (consume only)");
    return options;
}

void print_help(const po::options_description& options)
{
    std::cout << "minikafka-client - command line client for the minikafka message broker.\n\n"
                 "Usage:\n"
                 "  minikafka-client <command> [options]\n\n"
                 "Commands:\n"
                 "  create-topic --topic T                  create a new, empty topic\n"
                 "  produce --topic T [--key K]             send messages read from stdin,\n"
                 "                                          one message per line\n"
                 "  consume --topic T [--from N] [--max M]  print messages starting at offset N\n"
                 "          [--since S]                     (only those from the last S seconds)\n"
                 "  topics                                  list all topics\n\n"
              << options
              << "\nExamples:\n"
                 "  minikafka-client create-topic --topic orders\n"
                 "  echo \"hello\" | minikafka-client produce --topic orders --key user1\n"
                 "  minikafka-client consume --topic orders --from 0 --max 10\n"
                 "  minikafka-client topics\n";
}

std::uint16_t to_port(int value)
{
    if (value < 1 || value > 65535) {
        throw po::error("--port must be between 1 and 65535, got " + std::to_string(value));
    }
    return static_cast<std::uint16_t>(value);
}

std::uint64_t to_count(long long value, long long minimum, const std::string& option)
{
    if (value < minimum) {
        throw po::error("--" + option + " must be at least " + std::to_string(minimum) +
                        ", got " + std::to_string(value));
    }
    return static_cast<std::uint64_t>(value);
}

void check_command(const std::string& command)
{
    static const std::vector<std::string> commands{"create-topic", "produce", "consume", "topics"};
    if (command.empty()) {
        throw po::error("missing command (create-topic, produce, consume or topics)");
    }
    if (std::find(commands.begin(), commands.end(), command) == commands.end()) {
        throw po::error("unknown command '" + command + "'");
    }
}

void check_option_allowed(const po::variables_map& vm, const std::string& option,
                          const std::string& allowed_command, const std::string& command)
{
    if (vm.contains(option) && command != allowed_command) {
        throw po::error("option '--" + option + "' can only be used with '" + allowed_command +
                        "'");
    }
}

ClientOptions to_client_options(const po::variables_map& vm)
{
    ClientOptions options;
    options.command = vm.contains("command") ? vm["command"].as<std::string>() : "";
    check_command(options.command);
    check_option_allowed(vm, "key", "produce", options.command);
    check_option_allowed(vm, "from", "consume", options.command);
    check_option_allowed(vm, "max", "consume", options.command);
    check_option_allowed(vm, "since", "consume", options.command);

    if (options.command == "topics") {
        if (vm.contains("topic")) {
            throw po::error("command 'topics' does not take --topic");
        }
    } else if (vm.contains("topic")) {
        options.topic = vm["topic"].as<std::string>();
    } else {
        throw po::error("command '" + options.command + "' requires --topic");
    }
    options.host = vm["host"].as<std::string>();
    options.port = to_port(vm["port"].as<int>());
    if (vm.contains("key")) {
        options.key = vm["key"].as<std::string>();
    }
    if (vm.contains("from")) {
        options.from = to_count(vm["from"].as<long long>(), 0, "from");
    }
    if (vm.contains("max")) {
        options.max = to_count(vm["max"].as<long long>(), 1, "max");
    }
    if (vm.contains("since")) {
        const auto now = std::chrono::floor<std::chrono::milliseconds>(std::chrono::system_clock::now());
        options.since =
            now - std::chrono::seconds{to_count(vm["since"].as<long long>(), 0, "since")};
    }
    return options;
}

std::optional<ClientOptions> parse_options(int argc, char* argv[])
{
    auto description = make_options_description();
    po::options_description all_options;
    all_options.add(description).add_options()("command", po::value<std::string>());
    po::positional_options_description positional;
    positional.add("command", 1);

    po::variables_map vm;
    po::store(po::command_line_parser(argc, argv).options(all_options).positional(positional).run(),
              vm);
    if (vm.contains("help")) {
        print_help(description);
        return std::nullopt;
    }
    po::notify(vm);
    return to_client_options(vm);
}

void require_topic(minikafka::client::Client& client, const std::string& topic)
{
    const auto topics = client.list_topics();
    if (std::find(topics.begin(), topics.end(), topic) == topics.end()) {
        throw minikafka::client::BrokerError("topic '" + topic + "' does not exist");
    }
}

void run_create_topic(minikafka::client::Client& client, const ClientOptions& options)
{
    client.create_topic(options.topic);
    std::cout << "created topic '" << options.topic << "'\n";
}

void run_produce(minikafka::client::Client& client, const ClientOptions& options)
{
    require_topic(client, options.topic);
    std::uint64_t count = 0;
    std::uint64_t last_offset = 0;
    std::string line;
    while (std::getline(std::cin, line)) {
        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        last_offset = client.produce(options.topic, {options.key, line}).value;
        ++count;
    }
    std::cout << "produced " << count << " message(s) to topic '" << options.topic << "'";
    if (count > 0) {
        std::cout << " (offsets " << last_offset + 1 - count << "-" << last_offset << ")";
    }
    std::cout << '\n';
}

void print_record(const minikafka::protocol::Record& record)
{
    const std::chrono::zoned_time time{std::chrono::current_zone(), record.timestamp};
    std::cout << "offset=" << record.offset.value << std::format(" time={:%Y-%m-%dT%H:%M:%S}", time)
              << " key=" << record.message.key.value_or("null")
              << " value=" << record.message.value << '\n';
}

void run_consume(minikafka::client::Client& client, const ClientOptions& options)
{
    minikafka::protocol::Offset offset{options.from};
    std::uint64_t remaining = options.max.value_or(std::numeric_limits<std::uint64_t>::max());
    std::uint64_t printed = 0;
    std::uint64_t end_offset = 0;
    while (remaining > 0) {
        const auto result = client.fetch(options.topic, offset, remaining, options.since);
        end_offset = result.end_offset;
        std::for_each(result.records.begin(), result.records.end(), print_record);
        if (result.records.empty()) {
            break;
        }
        offset.value = result.records.back().offset.value + 1;
        remaining -= result.records.size();
        printed += result.records.size();
    }
    if (printed == 0) {
        std::cerr << "no messages at offset " << options.from << " (topic '" << options.topic
                  << "' has " << end_offset << " message(s))\n";
    }
}

void run_topics(minikafka::client::Client& client)
{
    const auto topics = client.list_topics();
    if (topics.empty()) {
        std::cout << "no topics\n";
    }
    for (const auto& topic : topics) {
        std::cout << topic << '\n';
    }
}

void run(const ClientOptions& options)
{
    minikafka::client::Client client(options.host, options.port);
    if (options.command == "create-topic") {
        run_create_topic(client, options);
    } else if (options.command == "produce") {
        run_produce(client, options);
    } else if (options.command == "consume") {
        run_consume(client, options);
    } else {
        run_topics(client);
    }
}

}

int main(int argc, char* argv[])
{
    try {
        const auto options = parse_options(argc, argv);
        if (!options) {
            return 0;
        }
        run(*options);
    } catch (const po::error& e) {
        std::cerr << "error: " << e.what() << "\nTry 'minikafka-client --help' for usage.\n";
        return kExitUsage;
    } catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << '\n';
        return kExitError;
    }
}
