/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * omnistream is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan
 * PSL v2. You may obtain a copy of Mulan PSL v2 at:
 *         http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY
 * KIND, EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 */

#include <gtest/gtest.h>

#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <iterator>
#include <memory>
#include <optional>
#include <string>

#include "runtime/state/UUID.h"
#include "streaming/runtime/streamrecord/StreamRecord.h"
#include "table/data/vectorbatch/VectorBatch.h"
#include "table/runtime/operators/sink/DiscardingSink.h"

namespace {
class DiscardingSinkTest : public testing::Test {
protected:
    void SetUp() override
    {
        if (const char* zone = std::getenv("TZ")) {
            previousTimeZone = zone;
        }
        outputPath = std::filesystem::temp_directory_path() / ("discarding-sink-" + UUID::randomUUID().ToString());
    }

    void TearDown() override
    {
        // Timestamp formatting sets the process time zone.
        if (previousTimeZone.has_value()) {
            EXPECT_EQ(setenv("TZ", previousTimeZone->c_str(), 1), 0);
        } else {
            EXPECT_EQ(unsetenv("TZ"), 0);
        }
        tzset();

        std::error_code error;
        std::filesystem::remove(outputPath, error);
        EXPECT_FALSE(error) << error.message();
    }

    std::string WriteTimestamps(const std::string& timeZone, std::initializer_list<int64_t> timestamps)
    {
        DiscardingSink sink({
            {"outputfile", outputPath.string()},
            {"inputTypes", {"TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)"}},
            {"timeZone", timeZone},
        });
        const auto rowCount = static_cast<int>(timestamps.size());
        std::unique_ptr<omnistream::VectorBatch> batch(
            omnistream::VectorBatch::CreateVectorBatch(
                rowCount, {omniruntime::type::DataTypeId::OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE}));
        int row = 0;
        for (const auto timestamp : timestamps) {
            batch->SetValueAt<int64_t>(0, row, timestamp);
            batch->setRowKind(row, RowKind::INSERT);
            ++row;
        }
        sink.invoke(new StreamRecord(batch.release()), SinkInputValueType::VEC_BATCH);

        std::ifstream output(outputPath);
        EXPECT_TRUE(output.is_open());
        return {std::istreambuf_iterator<char>(output), std::istreambuf_iterator<char>()};
    }

private:
    std::filesystem::path outputPath;
    std::optional<std::string> previousTimeZone;
};

TEST_F(DiscardingSinkTest, TimestampLtzOutputAppliesDaylightSavingTransition)
{
    // 06:59:59.999 UTC and 07:00:00.123 UTC at the spring transition in New York.
    EXPECT_EQ(
        WriteTimestamps("America/New_York", {1772953199999LL, 1772953200123LL}),
        "+I,2026-03-08 01:59:59.999\n+I,2026-03-08 03:00:00.123\n");
}

TEST_F(DiscardingSinkTest, TimestampLtzOutputUsesPositiveOffsetForFlinkGmtPlusEight)
{
    // 1970-01-01 23:45:00.123 UTC crosses midnight at UTC+08:00.
    EXPECT_EQ(WriteTimestamps("GMT+08:00", {85500123LL}), "+I,1970-01-02 07:45:00.123\n");
}
} // namespace
