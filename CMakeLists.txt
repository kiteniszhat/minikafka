cmake_minimum_required(VERSION 3.20)

project(minikafka
    VERSION 0.1.0
    DESCRIPTION "A very simplified Apache Kafka: message broker with a persistent append-only log"
    LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(POLICY CMP0167)
    cmake_policy(SET CMP0167 NEW)
endif()


find_package(Boost 1.74 REQUIRED COMPONENTS program_options)
find_package(Threads REQUIRED)

include(FetchContent)
FetchContent_Declare(nlohmann_json
    URL https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz
    URL_HASH SHA256=d6c65aca6b1ed68e7a182f4757257b107ae403032760ed6ef121c9d55e81757d)
FetchContent_MakeAvailable(nlohmann_json)


function(minikafka_enable_warnings target)
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
endfunction()


add_library(minikafka_protocol STATIC src/protocol/Messages.cpp)
target_include_directories(minikafka_protocol PUBLIC src)
target_link_libraries(minikafka_protocol
    PUBLIC nlohmann_json::nlohmann_json Boost::headers Threads::Threads)
minikafka_enable_warnings(minikafka_protocol)

# Append-only log of a single topic.
add_library(minikafka_storage STATIC src/storage/Log.cpp)
target_link_libraries(minikafka_storage PUBLIC minikafka_protocol)
minikafka_enable_warnings(minikafka_storage)


add_executable(minikafka-broker
    src/broker/main.cpp
    src/broker/Server.cpp
    src/broker/TopicManager.cpp)
target_link_libraries(minikafka-broker PRIVATE minikafka_storage Boost::program_options)
minikafka_enable_warnings(minikafka-broker)

add_executable(minikafka-client
    src/client/main.cpp
    src/client/Client.cpp)
target_link_libraries(minikafka-client PRIVATE minikafka_protocol Boost::program_options)
minikafka_enable_warnings(minikafka-client)


# Tests (GoogleTest). Run them with: ctest --test-dir build --output-on-failure
FetchContent_Declare(googletest
    URL https://github.com/google/googletest/releases/download/v1.17.0/googletest-1.17.0.tar.gz
    URL_HASH SHA256=65fab701d9829d38cb77c14acdc431d2108bfdbf8979e40eb8ae567edf10b27c)
FetchContent_MakeAvailable(googletest)

enable_testing()
add_executable(minikafka-tests
    tests/LogTest.cpp
    tests/BrokerTest.cpp
    src/broker/Server.cpp
    src/broker/TopicManager.cpp
    src/client/Client.cpp)
target_link_libraries(minikafka-tests PRIVATE minikafka_storage GTest::gtest_main)
minikafka_enable_warnings(minikafka-tests)
add_test(NAME minikafka-tests COMMAND minikafka-tests)
