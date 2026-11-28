cmake_minimum_required(VERSION 3.20)

project(minikafka
    VERSION 0.1.0
    DESCRIPTION "A very simplified Apache Kafka: message broker with a persistent append-only log"
    LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Use BoostConfig.cmake shipped with Boost instead of the deprecated FindBoost module.
if(POLICY CMP0167)
    cmake_policy(SET CMP0167 NEW)
endif()

# --- Dependencies -----------------------------------------------------------

# Boost.Asio is header-only; Boost.program_options is a compiled library.
find_package(Boost 1.74 REQUIRED COMPONENTS program_options)
find_package(Threads REQUIRED)

include(FetchContent)
FetchContent_Declare(nlohmann_json
    URL https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz
    URL_HASH SHA256=d6c65aca6b1ed68e7a182f4757257b107ae403032760ed6ef121c9d55e81757d)
FetchContent_MakeAvailable(nlohmann_json)

# --- Helpers ----------------------------------------------------------------

function(minikafka_enable_warnings target)
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
endfunction()

# --- Libraries --------------------------------------------------------------

# JSON request/response helpers shared by the broker and the client.
add_library(minikafka_protocol STATIC src/protocol/Messages.cpp)
target_include_directories(minikafka_protocol PUBLIC src)
target_link_libraries(minikafka_protocol
    PUBLIC nlohmann_json::nlohmann_json Boost::headers Threads::Threads)
minikafka_enable_warnings(minikafka_protocol)

# Append-only log of a single topic.
add_library(minikafka_storage STATIC src/storage/Log.cpp)
target_link_libraries(minikafka_storage PUBLIC minikafka_protocol)
minikafka_enable_warnings(minikafka_storage)

# --- Executables ------------------------------------------------------------

add_executable(minikafka-broker
    src/broker/main.cpp
    src/broker/Server.cpp
    src/broker/TopicManager.cpp)
target_link_libraries(minikafka-broker PRIVATE minikafka_storage Boost::program_options)
minikafka_enable_warnings(minikafka-broker)
