/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#pragma once
#include <gtest/gtest.h>
#include <filesystem>
#include <memory>
#include <optional>
#include <queue>
#include "table/runtime/operators/sort/RowTimeSortOperator.h"
#include "table/runtime/operators/sort/ProcTimeSortOperator.h"
#include "runtime/taskmanager/OmniRuntimeEnvironment.h"
#include "runtime/state/EmbeddedRocksDBStateBackend.h"
#include "runtime/state/heap/HeapRestoreBackendDelegate.h"
#include "table/typeutils/BinaryRowDataSerializer.h"
#include "table/data/writer/BinaryRowWriter.h"

namespace temporal_sort_test {
class Clock : public ProcessingTimeService {
public:
    int64_t now = 0;
    std::multimap<int64_t, ProcessingTimeCallback*> callbacks;
    int64_t getCurrentProcessingTime() override
    {
        return now;
    }
    ScheduledFutureTask* registerTimer(int64_t time, ProcessingTimeCallback* callback) override
    {
        callbacks.emplace(time, callback);
        return nullptr;
    }
    ScheduledFutureTask* scheduleWithFixedDelay(ProcessingTimeCallback*, long, long) override
    {
        return nullptr;
    }
    void advance(int64_t time)
    {
        now = time;
        while (!callbacks.empty() && callbacks.begin()->first <= time) {
            auto* callback = callbacks.begin()->second;
            callbacks.erase(callbacks.begin());
            callback->OnProcessingTime(time);
        }
    }
};

class Capture : public Output {
public:
    std::vector<std::unique_ptr<omnistream::VectorBatch>> batches;
    std::vector<std::string> events;
    void collect(void* value) override
    {
        std::unique_ptr<StreamRecord> record(static_cast<StreamRecord*>(value));
        batches.emplace_back(static_cast<omnistream::VectorBatch*>(record->getValue()));
        events.push_back("batch");
    }
    void emitWatermark(Watermark* mark) override
    {
        events.push_back("wm:" + std::to_string(mark->getTimestamp()));
    }
    void emitWatermarkStatus(WatermarkStatus*) override
    {
    }
    void close() override
    {
    }
};

inline nlohmann::json config(
    bool rowtime,
    std::vector<int> fields = {0},
    std::vector<bool> ascending = {true},
    std::vector<bool> nullsLast = {true})
{
    return {
        {"inputTypes", {"INT", "BIGINT", "VARCHAR", "INT"}},
        {"outputTypes", {"INT", "BIGINT", "VARCHAR", "INT"}},
        {"timeMode", rowtime ? "rowtime" : "proctime"},
        {"rowTimeIndex", rowtime ? 1 : -1},
        {"sortFieldIndices", fields},
        {"sortAscendingOrders", ascending},
        {"sortNullsIsLast", nullsLast}};
}

struct InputRow {
    std::optional<int> value;
    int64_t time;
    std::string text;
    int sequence;
};
inline omnistream::VectorBatch* batch(std::initializer_list<InputRow> rows)
{
    auto* result = new omnistream::VectorBatch(rows.size());
    auto* values = new omniruntime::vec::Vector<int32_t>(rows.size());
    auto* times = new omniruntime::vec::Vector<int64_t>(rows.size());
    auto* strings = new omniruntime::vec::Vector<omniruntime::vec::LargeStringContainer<std::string_view>>(rows.size());
    auto* sequence = new omniruntime::vec::Vector<int32_t>(rows.size());
    int i = 0;
    for (const auto& row : rows) {
        if (row.value.has_value())
            values->SetValue(i, *row.value);
        else
            values->SetNull(i);
        times->SetValue(i, row.time);
        auto text = row.text;
        omniruntime::vec::VectorHelper::VectorSetValue<omniruntime::type::OMNI_VARCHAR>(strings, i, &text);
        sequence->SetValue(i, row.sequence);
        result->setRowKind(i, RowKind::INSERT);
        ++i;
    }
    result->Append(values);
    result->Append(times);
    result->Append(strings);
    result->Append(sequence);
    return result;
}

class Harness {
public:
    Clock clock;
    Capture output;
    std::unique_ptr<BaseTemporalSortOperator> op;
    std::unique_ptr<omnistream::RuntimeEnvironmentV2> env;
    std::filesystem::path rocksPath;
    std::shared_ptr<RocksDBSharedResources> rocksResources;
    Harness(const nlohmann::json& description, bool rocks = false, bool open = true)
    {
        op = description.at("timeMode") == "rowtime"
                 ? std::unique_ptr<BaseTemporalSortOperator>(new RowTimeSortOperator(description, &output))
                 : std::unique_ptr<BaseTemporalSortOperator>(new ProcTimeSortOperator(description, &output));
        op->setProcessingTimeService(&clock);
        op->setup();
        env = std::make_unique<omnistream::RuntimeEnvironmentV2>();
        TaskInformationPOD task;
        task.setStateBackend(rocks ? "EmbeddedRocksDBStateBackend" : "HashMapStateBackend");
        auto cfg = task.getStreamConfigPOD();
        auto desc = cfg.getOperatorDescription();
        desc.setOperatorId("deadbeefdeadbeefdeadbeefdeadbeef");
        cfg.setOperatorDescription(desc);
        task.setStreamConfigPOD(cfg);
        if (rocks) {
            char path[] = "/tmp/temporal-sort-rocks-XXXXXX";
            rocksPath = mkdtemp(path);
            task.setRocksdbStorePaths({rocksPath.string()});
            // PoC tasks receive externally owned resources from the Java task.
            rocksResources =
                RocksDBMemoryControllerUtils::allocateRocksDBSharedResources(32 * 1024 * 1024, 0.5, 0.1, false);
            nlohmann::json taskJson = task;
            taskJson["cacheAddr"] = reinterpret_cast<uint64_t>(rocksResources->getCache().get());
            taskJson["writeBufferManagerAddr"] =
                reinterpret_cast<uint64_t>(rocksResources->getWriteBufferManager().get());
            taskJson["stateBackendManagedMemorySize"] = 32 * 1024 * 1024;
            task = taskJson.get<TaskInformationPOD>();
        }
        auto job = omnistream::JobIDPOD(1, 2);
        auto vertex = omnistream::JobVertexID(3, 4);
        env->SetTaskStateManager(
            std::make_shared<omnistream::TaskStateManager>(
                job,
                omnistream::ExecutionAttemptIDPOD::randomId(),
                new TaskLocalStateStore(job, vertex, 0, nullptr),
                new omnistream::NoOpCheckpoingResponder()));
        env->setTaskConfiguration(task);
        if (rocks) {
            StreamTaskStateInitializerImpl initializer(new EmbeddedRocksDBStateBackend(task), env.get());
            op->initializeState(&initializer, new BinaryRowDataSerializer(0));
        } else {
            StreamTaskStateInitializerImpl initializer(env.get());
            op->initializeState(&initializer, new BinaryRowDataSerializer(0));
        }
        if (open) op->open();
    }
    ~Harness()
    {
        op->close();
        op.reset();
        env.reset();
        if (!rocksPath.empty()) std::filesystem::remove_all(rocksPath);
    }
    void send(omnistream::VectorBatch* value)
    {
        StreamRecord record(value);
        op->processBatch(&record);
    }
    void watermark(int64_t time)
    {
        Watermark mark(time);
        op->ProcessWatermark(&mark);
    }
    std::vector<int> values(int column = 0) const
    {
        std::vector<int> result;
        for (const auto& b : output.batches)
            for (int i = 0; i < b->GetRowCount(); ++i)
                result.push_back(static_cast<omniruntime::vec::Vector<int32_t>*>(b->Get(column))->GetValue(i));
        return result;
    }
    // Exercise real snapshot iterators and production restore writers, including
    // timer queue entries, into a fresh heap operator before its open().
    void restoreInto(Harness& target)
    {
        auto resources = op->getKeyedStateBackend()->savepoint()->getSnapshotResources();
        auto* backend = dynamic_cast<HeapKeyedStateBackend<RowData*>*>(target.op->getKeyedStateBackend());
        ASSERT_NE(backend, nullptr);
        omnistream::HeapRestoreBackendDelegate<RowData*> restore(
            backend,
            std::shared_ptr<TypeSerializer>(new BinaryRowDataSerializer(0)),
            resources->getKeyGroupPrefixBytes());
        const auto& metadata = resources->getMetaInfoSnapshots();
        auto iterator = resources->createKVStateIterator();
        while (iterator->isValid()) {
            auto keyView = iterator->key();
            std::vector<int8_t> key(keyView.begin(), keyView.end());
            const int id = iterator->kvStateId();
            if (metadata[id]->getBackendStateType() == StateMetaInfoSnapshot::BackendStateType::PRIORITY_QUEUE) {
                auto writer = restore.createPQState(id, *metadata[id]);
                writer->writeEntry(key, {});
                writer->flush();
            } else {
                auto writer = restore.createKVState(id, *metadata[id]);
                writer->setKeyGroupId(iterator->keyGroup());
                writer->writeEntry(key, iterator->value());
                writer->flush();
            }
            iterator->next();
        }
        iterator->close();
        resources->cleanup();
        target.op->open();
    }
};
} // namespace temporal_sort_test
