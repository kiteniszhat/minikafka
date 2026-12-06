#include "storage/Log.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <optional>

namespace {

using minikafka::protocol::Message;
using minikafka::protocol::Offset;
using minikafka::protocol::Timestamp;
using minikafka::storage::Log;

class LogTest : public testing::Test {
protected:
    void SetUp() override { std::filesystem::remove(path_); }
    void TearDown() override { std::filesystem::remove(path_); }

    const std::filesystem::path path_ =
        std::filesystem::temp_directory_path() / "minikafka-test.log";
};

TEST_F(LogTest, AppendAndRead)
{
    Log log(path_);
    EXPECT_EQ(log.append(Message{"user1", "first"}).value, 0u);
    EXPECT_EQ(log.append(Message{std::nullopt, "second"}).value, 1u);
    EXPECT_EQ(log.append(Message{std::nullopt, "third"}).value, 2u);
    EXPECT_EQ(log.size(), 3u);

    const auto records = log.read(Offset{1}, 10, Timestamp{});
    ASSERT_EQ(records.size(), 2u);
    EXPECT_EQ(records[0].offset.value, 1u);
    EXPECT_EQ(records[0].message.key, std::nullopt);
    EXPECT_EQ(records[0].message.value, "second");
    EXPECT_EQ(records[1].offset.value, 2u);
    EXPECT_EQ(records[1].message.value, "third");
}

TEST_F(LogTest, MessagesSurviveReopening)
{
    {
        Log log(path_);
        log.append(Message{"user1", "first"});
        log.append(Message{"user1", "second"});
    } 

    Log reopened(path_);
    EXPECT_EQ(reopened.size(), 2u);
    const auto records = reopened.read(Offset{0}, 10, Timestamp{});
    ASSERT_EQ(records.size(), 2u);
    EXPECT_EQ(records[0].message.key, "user1");
    EXPECT_EQ(records[0].message.value, "first");
    EXPECT_EQ(records[1].message.value, "second");
    EXPECT_EQ(reopened.append(Message{std::nullopt, "third"}).value, 2u);
}

}
