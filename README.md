# minikafka

A very simplified [Apache Kafka](https://kafka.apache.org/) written in C++20: a message broker that stores messages in a persistent, append-only log, plus a command line client to create topics, produce and consume messages.

**Status: alpha** 

What it does:

- topics, each stored as one append-only file,
- messages with an optional key and a value,
- reading from any offset; data survives a broker restart,
- a simple line-based JSON protocol over TCP.

## Dependencies

- C++20 compiler whose standard library has `std::format` and `<chrono>` time zones (GCC 14+)
- CMake 3.20 or newer
- Boost 1.74 or newer (Asio, program_options)
- nlohmann/json 3.11.3 and GoogleTest 1.17.0 are downloaded automatically by CMake

Ubuntu / Debian:

```sh
sudo apt update
sudo apt install build-essential g++-14 cmake libboost-dev libboost-program-options-dev
```

If your default `g++` is older than 14 (e.g. Ubuntu 24.04), add `-DCMAKE_CXX_COMPILER=g++-14` to the first `cmake` command below.

## Build

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

This produces two programs:

- `build/minikafka-broker`: the broker
- `build/minikafka-client`: the command line client

Both print their usage and options with `-h` / `--help`.

## Usage

Start the broker in one terminal. It listens on port 9092 and keeps its data in `./data` by default:

```text
$ ./build/minikafka-broker --port 9092 --data-dir ./data
minikafka broker listening on port 9092, data directory: /home/user/minikafka/data, topics: 0
```

In a second terminal, create a topic and produce messages. `produce` reads messages from standard input, one message per line:

```text
$ ./build/minikafka-client create-topic --topic orders
created topic 'orders'

$ printf "first\nsecond\n" | ./build/minikafka-client produce --topic orders --key user1
produced 2 message(s) to topic 'orders' (offsets 0-1)

$ echo "third" | ./build/minikafka-client produce --topic orders
produced 1 message(s) to topic 'orders' (offsets 2-2)
```

Without a pipe, `produce` reads lines typed in the terminal until `Ctrl+D`.

Consume messages, either all of them, starting at a given offset, or only recent ones. Every message shows the local time at which the broker stored it:

```text
$ ./build/minikafka-client consume --topic orders
offset=0 time=2026-12-05T14:30:05.123 key=user1 value=first
offset=1 time=2026-12-05T14:30:05.125 key=user1 value=second
offset=2 time=2026-12-05T14:35:12.480 key=null value=third

$ ./build/minikafka-client consume --topic orders --from 1 --max 1
offset=1 time=2026-12-05T14:30:05.125 key=user1 value=second

$ ./build/minikafka-client consume --topic orders --since 300
offset=2 time=2026-12-05T14:35:12.480 key=null value=third

$ ./build/minikafka-client topics
orders
```

Stop the broker with `Ctrl+C` and start it again. The messages are still there:

```text
$ ./build/minikafka-broker --port 9092 --data-dir ./data
minikafka broker listening on port 9092, data directory: /home/user/minikafka/data, topics: 1

$ ./build/minikafka-client consume --topic orders
offset=0 time=2026-12-05T14:30:05.123 key=user1 value=first
offset=1 time=2026-12-05T14:30:05.125 key=user1 value=second
offset=2 time=2026-12-05T14:35:12.480 key=null value=third
```

### Client commands

| Command | Description |
|---|---|
| `create-topic --topic T` | create a new, empty topic |
| `produce --topic T [--key K]` | send messages from stdin, one per line, all with key `K` (or no key) |
| `consume --topic T [--from N] [--max M] [--since S]` | print messages starting at offset `N` (default 0), at most `M` (default all); with `--since`, only those stored in the last `S` seconds |
| `topics` | list all topics |

`--host` (default `127.0.0.1`) and `--port` (default `9092`) select the broker.

### Errors

Errors are printed to stderr with a short explanation, for example:

```text
$ ./build/minikafka-client topics
error: cannot connect to broker at 127.0.0.1:9092 (Connection refused). Is the broker running?

$ ./build/minikafka-client consume --topic payments
error: topic 'payments' does not exist

$ ./build/minikafka-client consume --topic orders --from -1
error: --from must be at least 0, got -1
Try 'minikafka-client --help' for usage.
```

Exit codes: `0` success, `1` runtime error (broker unreachable, topic does not exist, ...), `2` invalid command line arguments.

## Architecture

```text
 minikafka-client                         minikafka-broker
 ┌────────────────────┐   JSON lines   ┌────────────────────────────────┐
 │ main.cpp (CLI)     │     over TCP   │ main.cpp (options)             │
 │ Client             │ ─────────────► │ Server ── dispatch()           │
 │                    │ ◄───────────── │   └─ TopicManager              │
 └────────────────────┘                │        └─ Log (one per topic)  │
                                       └───────────────┬────────────────┘
                                                       ▼
                                            data/<topic>.log files
```

### Modules

| Module | Files | Responsibility |
|---|---|---|
| protocol | `src/protocol/Messages.{h,cpp}` | `Offset` (with `<=>`) / `Message` / `Record` types, one struct per request type (`Request` = `std::variant` of them), building responses, JSON conversion, reading and writing one JSON line on a socket |
| storage | `src/storage/Log.{h,cpp}` | append-only log of one topic: `append()` returns the new offset, `read(from, max, since)` returns records; thread-safe (own `std::shared_mutex`) |
| broker | `src/broker/TopicManager.{h,cpp}` | owns all `Log`s, maps topic names to files, validates names, loads existing topics on start; thread-safe (own `std::shared_mutex`) |
| broker | `src/broker/Server.{h,cpp}`, `main.cpp` | synchronous TCP server, one `std::jthread` per connection; `std::visit` calls the `dispatch()` overload for each request type |
| client | `src/client/Client.{h,cpp}`, `main.cpp` | connection to the broker and the command line interface |

The broker serves **many clients at once**: every accepted connection is handled in its own `std::jthread`. Shared data is guarded by reader-writer locks (`std::shared_mutex`) at two levels:

- `TopicManager` has one lock for the map of topics. Looking a topic up or listing topics takes it shared (many threads at once); `create_topic` takes it exclusively. It is held only for the lookup itself.
- Every `Log` (topic) has its own lock. `read()` takes it shared, `append()` exclusively, so a log file is never written by two threads together and never read while a message is half written.

So requests on **different topics run in parallel**, fetches of the **same topic** run together, and a produce waits only for requests on its own topic. No thread ever holds both locks at once, so they cannot deadlock. Waiting for the network (or for an interactive `produce` waiting for input) happens outside any lock, so it does not block other clients.

### File format

Every topic is one file `<data-dir>/<topic>.log`. Each line is one message as JSON:

```text
{"key":"user1","timestamp":1796477405123,"value":"first"}
{"key":"user1","timestamp":1796477405125,"value":"second"}
{"key":null,"timestamp":1796477712480,"value":"third"}
```

- The **offset** of a message is its line number, counting from 0.
- The **timestamp** is the time at which the broker appended the message, in milliseconds since 1970-01-01 UTC (a `std::chrono::system_clock` time point). Lines written before timestamps were added have no `timestamp` and count as time 0.
- New messages are only appended at the end. Existing lines are never changed.
- On start the broker counts the lines of every file to find the next offset.
- After every message the file is flushed, so stopping the broker with `Ctrl+C` does not lose acknowledged messages.
- Newlines and quotes inside a value are escaped by JSON, so one message is always exactly one line.
- Topic names may contain only letters, digits, `.`, `_` and `-` (max 100 characters), so a name is always a safe file name.

### Protocol

The client and the broker exchange JSON objects, **one object per line** (terminated by `\n`). Every request has a `type` field. Every response has `"status": "ok"` or `"status": "error"` with an `error` message.

| Request | Successful response |
|---|---|
| `{"type":"create_topic","topic":"orders"}` | `{"status":"ok"}` |
| `{"type":"produce","topic":"orders","key":"user1","value":"first"}` | `{"status":"ok","offset":0}` |
| `{"type":"fetch","topic":"orders","offset":0,"max":10,"since":0}` | `{"status":"ok","records":[{"offset":0,"timestamp":1796477405123,"key":"user1","value":"first"}],"end_offset":3}` |
| `{"type":"list_topics"}` | `{"status":"ok","topics":["orders"]}` |

Error example:

```text
{"type":"produce","topic":"payments","value":"x"}
{"status":"error","error":"topic 'payments' does not exist"}
```

Details:

- In `produce` the `key` may be missing or `null`.
- `end_offset` is the number of messages in the topic, which is also the offset of the next message.
- In `fetch` the `since` field is optional (milliseconds since 1970, default 0). Only records with `timestamp >= since` are returned. The client computes it as "now minus `--since` seconds".
- One `fetch` returns at most 1000 records. The client keeps fetching until it has `--max` messages or reaches the end of the topic.

Because the protocol is plain text, it can be tried by hand, e.g. with `nc localhost 9092`.

## Libraries used

| Library | Used for | Why |
|---|---|---|
| [Boost.Asio](https://www.boost.org/doc/libs/release/doc/html/boost_asio.html) | TCP sockets in the broker and the client | portable, well known networking library; the synchronous API keeps the code short and easy to follow |
| [Boost.program_options](https://www.boost.org/doc/libs/release/doc/html/program_options.html) | command line parsing and `--help` | handles options, default values, positional arguments, type conversion and error messages, and generates the option list for `--help` |
| [nlohmann/json](https://github.com/nlohmann/json) | protocol messages and the topic file format | easy to read API (`json["key"]`, `get<T>()`), header-only, can convert custom structs (`Message`, `Record`) to and from JSON |
| [GoogleTest](https://github.com/google/googletest) | unit tests | the most widely used C++ testing library: test fixtures, readable `EXPECT_EQ` failure messages, works with `ctest` |

## Tests

Unit tests of the topic log (`tests/LogTest.cpp`, GoogleTest): `append()` returns consecutive offsets, `read()` returns the right messages from a given offset, and messages survive reopening the log file (a broker restart).

A concurrency test (`tests/BrokerTest.cpp`) starts a real broker inside the test program and lets 8 clients, each in its own thread, produce to the same topic at the same moment: every message must get its own offset and be stored exactly once, at that offset.

The normal build also builds the tests; run them with:

```sh
ctest --test-dir build --output-on-failure
```

or run `build/minikafka-tests` directly to see every test.

