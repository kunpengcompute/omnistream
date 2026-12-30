/*
 * Copyright (c) 2026 Huawei Technologies Co., Ltd.
 * omnistream is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan
 * PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *         http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY
 * KIND, EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 */

#include <stdexcept>
#include <iostream>
#include <regex>
#include <streaming/runtime/tasks/omni/OmniStreamTask.h>
#include <utility>
#include "operatorconstants.h"
#include "StreamFlatMap.h"
#include "table/runtime/operators/TableOperatorConstants.h"
#include "StreamCalcBatch.h"
#include "StreamExpand.h"
#include "StreamSource.h"
#include "StreamMap.h"
#include "StreamFilter.h"
#include "StreamGroupedReduceOperator.h"
#include "table/runtime/operators/aggregate/GroupAggFunction.h"
#include "table/runtime/operators/aggregate/GroupTableAggregateFunction.h"
#include "table/runtime/operators/deduplicate/RowTimeDeduplicateFunction.h"
#include "table/runtime/operators/deduplicate/window/RowTimeWindowDeduplicateProcessor.h"
#include "table/runtime/operators/misc/DropUpdateBeforeOperator.h"
#include "table/runtime/operators/deduplicate/ProcTimeDeduplicateKeepFirstRowFunction.h"
#include "table/runtime/operators/deduplicate/ProcTimeDeduplicateKeepLastRowFunction.h"
#include "table/runtime/operators/sort/RowTimeSortOperator.h"
#include "table/runtime/operators/sort/ProcTimeSortOperator.h"
#include "streaming/api/operators/KeyedProcessOperator.h"
#include "table/runtime/operators/join/stream/StreamingJoinOperator.h"
#include "table/runtime/operators/join/stream/StreamingSemiAntiJoinOperator.h"
#include "core/typeinfo/TypeInfoFactory.h"
#include "table/runtime/operators/wmassigners/WatermarkAssignerOperator.h"
#include "table/runtime/operators/sink/SinkOperator.h"
#include "table/runtime/operators/sink/TimeStampInserterSinkOperator.h"
#include "streaming/api/operators/ProcessOperator.h"
#include "streaming/api/functions/sink/filesystem/StreamingFileWriter.h"
#include "streaming/api/functions/sink/filesystem/PartitionCommitter.h"
#include "runtime/operators/join/lookup/LookupJoinRunner.h"
#include "table/runtime/operators/source/InputFormatSourceFunction.h"
#include "table/runtime/operators/source/ValuesSourceFunction.h"
#include "table/runtime/operators/source/csv/CsvInputFormat.h"
#include "runtime/operators/window/LocalSlicingWindowAggOperator.h"
#include "streaming/runtime/tasks/ChainingOutput.h"
#include "datagen/nexmark/NexmarkSourceFunction.h"
#include "runtime/operators/sink/ConstraintEnforcer.h"
#include "table/runtime/operators/rank/AppendOnlyFirstNFunction.h"
#include "table/runtime/operators/rank/AppendOnlyTopNFunction.h"
#include "table/runtime/operators/rank/RetractableTopNFunction.h"
#include "table/runtime/operators/overaggregate/ProcTimeUnboundedPrecedingFunction.h"
#include "table/runtime/operators/overaggregate/ProcTimeRowsBoundedPrecedingFunction.h"
#include "table/runtime/operators/overaggregate/ProcTimeRangeBoundedPrecedingFunction.h"
#include "table/runtime/operators/overaggregate/AbstractRowTimeUnboundedPrecedingOver.h"
#include "table/runtime/operators/overaggregate/RowTimeRowsUnboundedPrecedingFunction.h"
#include "table/runtime/operators/overaggregate/RowTimeRangeUnboundedPrecedingFunction.h"
#include "table/runtime/operators/overaggregate/RowTimeRowsBoundedPrecedingFunction.h"
#include "table/runtime/operators/overaggregate/RowTimeRangeBoundedPrecedingFunction.h"
#include "table/runtime/operators/window/processor/AbstractWindowAggProcessor.h"
#include "table/runtime/operators/window/SlicingWindowOperator.h"
#include "table/runtime/operators/window/processor/WindowRankProcessor.h"
#include "table/runtime/operators/rank/FastTop1Function.h"
#include "table/runtime/operators/rank/UpdatableTopNFunction.h"
#include "table/runtime/operators/join/window/InnerJoinOperator.h"
#include "table/runtime/operators/join/window/LeftOuterJoinOperator.h"
#include "table/runtime/operators/join/window/RightOuterJoinOperator.h"
#include "table/runtime/operators/join/window/FullOuterJoinOperator.h"
#include "table/runtime/operators/join/temporal/TemporalRowTimeJoinOperator.h"
#include "table/runtime/operators/join/temporal/TemporalProcessTimeJoinOperator.h"
#include "table/runtime/operators/join/interval/RowTimeIntervalJoinOperator.h"
#include "table/runtime/operators/join/interval/ProcTimeIntervalJoinOperator.h"
#include "runtime/operators/window/AggregateWindowOperator.h"
#include "runtime/operators/window/tvf/WindowTableFunctionOperator.h"
#include "table/runtime/operators/sink/SinkUpsertMaterializer.h"
#include "datagen/meituan/JoinSource.h"
#include "datagen/meituan/MTFilterFunc.h"
#include "connector/kafka/source/KafkaSource.h"
#include "api/operators/SourceOperator.h"
#include "connector/kafka/sink/DeliveryGuarantee.h"
#include "connector/kafka/sink/KafkaSink.h"
#include "streaming/api/operators/sink/SinkWriterOperator.h"
#include "streaming/api/operators/sink/CommitterOperator.h"
#include "connector/kafka/sink/ProducerConfig.h"
#include "connector/kafka/utils/ConfigLoader.h"
#include "co/KeyedCoProcessOperator.h"
#include "table/runtime/operators/correlate/StreamCorrelateOperator.h"
#include "StreamOperatorFactory.h"
#include "runtime/checkpoint/FlinkSavepointAdaptorInfo.h"
#include "runtime/checkpoint/StreamingJoinSavepointUtil.h"
#include "runtime/checkpoint/WindowAggSavepointCompatibility.h"

namespace omnistream {

namespace {

using RankProcessFunction = AbstractTopNFunction<RowData*>;

RankProcessFunction* CreateRankFunction(const nlohmann::json& description)
{
    if (!description.contains("processFunction") || !description["processFunction"].is_string()) {
        return nullptr;
    }
    const auto processFunction = description["processFunction"].get<std::string>();
    if (processFunction == "AppendOnlyFirstNFunction") {
        return new AppendOnlyFirstNFunction<RowData*>(description);
    }
    if (processFunction == "AppendOnlyTopNFunction") {
        return new AppendOnlyTopNFunction<RowData*>(description);
    }
    if (processFunction == "RetractableTopNFunction") {
        return new RetractableTopNFunction<RowData*>(description);
    }
    if (processFunction == "FastTop1Function") {
        return new FastTop1Function<RowData*>(description);
    }
    return nullptr;
}

enum class ProcTimeDedupKind {
    None,
    KeepFirst,
    KeepLast,
    RowTime
};

// a158e28b / 008259ae: EXPLAIN 名 Deduplicate(...) + isRowtime/keepLastRow。
// 当前分支另外用 processFunction 区分 ChangelogNormalize 与 proc-time Keep-Last。
// keepLastRow 缺省 true，避免没写字段时被当成 Keep-First。
ProcTimeDedupKind ClassifyDeduplicate(const nlohmann::json& description, const std::string& name)
{
    const auto processFunction = description.value("processFunction", "");
    if (processFunction == "ProcTimeDeduplicateKeepFirstRowFunction") {
        return ProcTimeDedupKind::KeepFirst;
    }
    if (processFunction == "ProcTimeDeduplicateKeepLastRowFunction") {
        return ProcTimeDedupKind::KeepLast;
    }
    const bool namedDedup = !name.empty() && name[0] == 'D';
    const bool isRowtime = description.value("isRowtime", false);
    if (!namedDedup && !isRowtime) {
        return ProcTimeDedupKind::None;
    }
    if (isRowtime) {
        return ProcTimeDedupKind::RowTime;
    }
    return description.value("keepLastRow", true) ? ProcTimeDedupKind::KeepLast : ProcTimeDedupKind::KeepFirst;
}

StreamOperator* CreateDeduplicateOp(
    ProcTimeDedupKind kind,
    const nlohmann::json& description,
    WatermarkGaugeExposingOutput* chainOutput,
    std::shared_ptr<omnistream::OmniStreamTask> task)
{
    if (kind == ProcTimeDedupKind::None) {
        return nullptr;
    }
    if (kind == ProcTimeDedupKind::KeepFirst) {
        auto* function = new ProcTimeDeduplicateKeepFirstRowFunction(description);
        auto* op = new KeyedProcessOperator(function, chainOutput, description);
        if (task) {
            op->setup(std::move(task));
        } else {
            op->setup();
        }
        op->setDescription(description);
        op->setFlinkSavepointUnsupported(
            "ProcTimeDeduplicateKeepFirstRowFunction uses a seen-flag state, "
            "not compatible with RowTime DeduplicateAdaptor");
        LOG("Routed proc-time Deduplicate -> ProcTimeDeduplicateKeepFirstRowFunction");
        return static_cast<OneInputStreamOperator*>(op);
    }
    if (kind == ProcTimeDedupKind::KeepLast) {
        nlohmann::json desc = description;
        // EXPLAIN 名 Deduplicate(keep=[LastRow]) 没有 processFunction。那是 append-only
        // proc-time 去重，对应 Flink processLastRowOnProcTime（inputInsertOnly=true）。
        // processFunction 显式为 KeepLast 时保留 JSON 里的 inputInsertOnly，ChangelogNormalize 为 false。
        if (description.value("processFunction", "") != "ProcTimeDeduplicateKeepLastRowFunction" &&
            !desc.contains("inputInsertOnly")) {
            desc["inputInsertOnly"] = true;
        }
        const bool inputInsertOnly = desc.value("inputInsertOnly", false);
        auto* function = new ProcTimeDeduplicateKeepLastRowFunction(desc);
        auto* op = new KeyedProcessOperator(function, chainOutput, desc);
        if (task) {
            op->setup(std::move(task));
        } else {
            op->setup();
        }
        op->setDescription(desc);
        // ChangelogNormalize 与 append-only proc-time Deduplicate 复用同一 Function，
        // 仅以 inputInsertOnly 区分。
        if (inputInsertOnly) {
            op->setFlinkSavepointUnsupported("proc-time Deduplicate savepoints are unsupported");
            LOG("Routed ProcTimeDeduplicateKeepLastRowFunction -> proc-time Deduplicate (inputInsertOnly=true)");
        } else {
            op->setFlinkSavepointUnsupported("ChangelogNormalize savepoints are unsupported");
            LOG("Routed ProcTimeDeduplicateKeepLastRowFunction -> ChangelogNormalize (inputInsertOnly=false)");
        }
        return static_cast<OneInputStreamOperator*>(op);
    }
    auto* func = new RowTimeDeduplicateFunction(description);
    auto* op = new KeyedProcessOperator(func, chainOutput, description);
    if (task) {
        op->setup(std::move(task));
    } else {
        op->setup();
    }
    op->setDescription(description);
    op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
    LOG("Routed Deduplicate -> RowTimeDeduplicateFunction");
    return static_cast<OneInputStreamOperator*>(op);
}

template <typename OperatorT>
void ConfigureRankSavepoint(OperatorT* op, const nlohmann::json& description)
{
    op->setDescription(description);
    const auto processFunction = description.value("processFunction", "");
    if (processFunction == "AppendOnlyFirstNFunction") {
        // Flink AppendOnlyFirstNFunction: ValueState<Integer> "counterState" + IntSerializer.
        op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
    } else if (processFunction == "AppendOnlyTopNFunction") {
        if (description.contains("sortFieldIndices") && description["sortFieldIndices"].empty()) {
            // SP-INTEROP: streaming Limit shape (empty sort key). The AppendOnlyTopN
            // savepoint adaptor is not audited for the arity-0 sort key group, so mark
            // unsupported instead.
            op->setFlinkSavepointUnsupported(
                "Streaming Limit (empty sort key) native state is not convertible by the "
                "AppendOnlyTopN savepoint adaptor, which requires at least one sort column");
        } else {
            op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
        }
    } else if (processFunction == "RetractableTopNFunction") {
        // SP-INTEROP: no savepoint adaptor converts the retract state yet.
        op->setFlinkSavepointUnsupported(
            "Streaming Limit retract state is not convertible by any existing savepoint adaptor");
    } else if (processFunction == "FastTop1Function") {
        op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
    }
}

template <typename OperatorT>
void configureSavepoint(
    OperatorT* op,
    const char* operatorType,
    const nlohmann::json& description,
    const FlinkSavepointAdaptorInfo& adaptorInfo)
{
    op->setDescription(description);
    if (adaptorInfo.type == FlinkSavepointAdaptorType::None) {
        op->setFlinkSavepointUnsupported(adaptorInfo.reason);
    } else {
        op->setFlinkSavepointAdaptor(adaptorInfo.type);
    }
    INFO_RELEASE(
        "StreamOperatorFactory configured compatible savepoint adaptor: operatorType="
        << operatorType << ", adaptorType=" << flinkSavepointAdaptorTypeName(adaptorInfo.type)
        << ", adaptorTypeCode=" << static_cast<int>(adaptorInfo.type)
        << ", reason=" << (adaptorInfo.reason.empty() ? "<none>" : adaptorInfo.reason));
}

bool IsProcTimeIntervalJoin(const nlohmann::json& description)
{
    return description.is_object() && description.contains("operator") && description["operator"].is_string() &&
           description["operator"].get<std::string>() == "ProcTimeIntervalJoin";
}

bool IsProcTimeIntervalJoin(const std::string& description)
{
    if (description.empty()) {
        return false;
    }
    try {
        return IsProcTimeIntervalJoin(nlohmann::json::parse(description));
    } catch (const std::exception&) {
        return false;
    }
}

} // namespace

StreamOperator* StreamOperatorFactory::createOperatorAndCollector(
    omnistream::OperatorConfig& opConfig, WatermarkGaugeExposingOutput* chainOutput)
{
    // NOT_IMPL_EXCEPTION
    auto uniqueName = opConfig.getUniqueName();
    LOG("getUniqueName :" + uniqueName);

    if (uniqueName == OPERATOR_NAME_STREAM_EXPAND) {
        auto* execExpand = new StreamExpand(opConfig.getDescription(), chainOutput);
        execExpand->setup();
        LOG("Operator StreamExpand address  " + std::to_string(reinterpret_cast<long>(execExpand)));
        return static_cast<OneInputStreamOperator*>(execExpand);
    } else if (uniqueName == OPERATOR_NAME_STREAM_CALC) {
        auto* execCalc = new StreamCalcBatch(opConfig.getDescription(), chainOutput);
        execCalc->setup();
        LOG("Operator StreamCalcBatch address  " + std::to_string(reinterpret_cast<long>(execCalc)));
        return static_cast<OneInputStreamOperator*>(execCalc);
    } else if (uniqueName == OPERATOR_NAME_STREAM_JOIN || uniqueName == OPERATOR_NAME_STREAM_SEMI_ANTI_JOIN) {
        const auto& desc = opConfig.getDescription();
        std::string joinType = desc.contains("joinType") ? desc["joinType"].get<std::string>() : "InnerJoin";
        if (joinType == "LeftSemiJoin" || joinType == "LeftAntiJoin") {
            LOG("Generating StreamingSemiAntiJoinOperator...");
            auto* op = new StreamingSemiAntiJoinOperator<RowData*>(desc, chainOutput);
            op->setup();
            return static_cast<TwoInputStreamOperator*>(op);
        }
        LOG("Generating StreamingJoinOperator...");
        auto opDescriptionJSON = opConfig.getDescription();
        auto* op = new StreamingJoinOperator<RowData*>(opDescriptionJSON, chainOutput);
        op->setup();
        op->setDescription(opDescriptionJSON);
        const FlinkSavepointAdaptorType adaptorType =
            omnistream::StreamingJoinSavepointUtil::getAdaptorType(opDescriptionJSON);
        if (adaptorType == FlinkSavepointAdaptorType::None) {
            op->setFlinkSavepointUnsupported(
                omnistream::StreamingJoinSavepointUtil::buildUnsupportedReason(opDescriptionJSON));
        } else {
            op->setFlinkSavepointAdaptor(adaptorType);
        }
        return static_cast<TwoInputStreamOperator*>(op);
    } else if (uniqueName == OPERATOR_NAME_WATERMARK_ASSIGNER) {
        auto* watermarkAssignerOperator = new WatermarkAssignerOperator(
            chainOutput,
            opConfig.getDescription()["rowtimeFieldIndex"],
            4000,
            opConfig.getDescription()["idleTimeout"],
            nullptr);
        watermarkAssignerOperator->setup();
        return static_cast<OneInputStreamOperator*>(watermarkAssignerOperator);
    } else if (uniqueName == OPERATOR_NAME_ROW_TIME_SORT || uniqueName == OPERATOR_NAME_PROC_TIME_SORT) {
        BaseTemporalSortOperator* op = uniqueName == OPERATOR_NAME_ROW_TIME_SORT
                                           ? static_cast<BaseTemporalSortOperator*>(
                                                 new RowTimeSortOperator(opConfig.getDescription(), chainOutput))
                                           : static_cast<BaseTemporalSortOperator*>(
                                                 new ProcTimeSortOperator(opConfig.getDescription(), chainOutput));
        op->setup();
        return static_cast<OneInputStreamOperator*>(op);
    } else if (uniqueName == OPERATOR_NAME_KEYED_PROCESS_OPERATOR) {
        if (auto* dedup = CreateDeduplicateOp(
                ClassifyDeduplicate(opConfig.getDescription(), opConfig.getName()),
                opConfig.getDescription(),
                chainOutput,
                nullptr)) {
            return dedup;
        } else if (
            opConfig.getDescription().contains("processFunction") &&
            opConfig.getDescription()["processFunction"] == "GroupTableAggregateFunction") {
            GroupTableAggregateFunction* func = new GroupTableAggregateFunction(0l, opConfig.getDescription());
            auto* op = new KeyedProcessOperator(func, chainOutput, opConfig.getDescription());
            op->setup();
            op->setDescription(opConfig.getDescription());
            op->setFlinkSavepointUnsupported(
                "GroupTableAggregateFunction v1: savepoint restore from Flink-native format is not supported yet");
            LOG("Operator KeyedProcessOperator address  " + std::to_string(reinterpret_cast<long>(op)));
            return static_cast<OneInputStreamOperator*>(op);
        } else if (
            opConfig.getDescription().contains("processFunction") &&
            opConfig.getDescription()["processFunction"] == "ProcTimeUnboundedPrecedingFunction") {
            // OmniStream native OverAggregate v1 (OperatorConfig/test path). The
            // production path (CreateKeyedProcessOp below) dispatches on the same
            // processFunction marker; this overload is used by the unit tests,
            // which build operators from OperatorConfig instead of OperatorPOD.
            ProcTimeUnboundedPrecedingFunction* func =
                new ProcTimeUnboundedPrecedingFunction(0l, opConfig.getDescription());
            auto* op = new KeyedProcessOperator(func, chainOutput, opConfig.getDescription());
            op->setup();
            op->setFlinkSavepointUnsupported(
                "OverAggregate (ProcTimeUnboundedPreceding) native state is not convertible by any "
                "existing savepoint adaptor");
            op->setDescription(opConfig.getDescription());
            LOG("Operator KeyedProcessOperator (over) address  " + std::to_string(reinterpret_cast<long>(op)));
            return static_cast<OneInputStreamOperator*>(op);
        } else if (
            opConfig.getDescription().contains("processFunction") &&
            opConfig.getDescription()["processFunction"] == "ProcTimeRowsBoundedPrecedingFunction") {
            // OmniStream native OverAggregate v1 ROWS-bounded variant (unit-test
            // path). Same dispatch marker scheme as the unbounded branch above.
            ProcTimeRowsBoundedPrecedingFunction* func =
                new ProcTimeRowsBoundedPrecedingFunction(0l, opConfig.getDescription());
            auto* op = new KeyedProcessOperator(func, chainOutput, opConfig.getDescription());
            op->setup();
            op->setFlinkSavepointUnsupported(
                "OverAggregate (ProcTimeRowsBoundedPreceding) native state is not convertible by any "
                "existing savepoint adaptor");
            op->setDescription(opConfig.getDescription());
            LOG("Operator KeyedProcessOperator (over-rows-bounded) address  " +
                std::to_string(reinterpret_cast<long>(op)));
            return static_cast<OneInputStreamOperator*>(op);
        } else if (
            opConfig.getDescription().contains("processFunction") &&
            opConfig.getDescription()["processFunction"] == "ProcTimeRangeBoundedPrecedingFunction") {
            // OmniStream native OverAggregate v1 RANGE-bounded variant (unit-test
            // path). Timer-driven: processElement only buffers rows and
            // registers processing-time timers, output happens in onTimer.
            ProcTimeRangeBoundedPrecedingFunction* func =
                new ProcTimeRangeBoundedPrecedingFunction(0l, opConfig.getDescription());
            auto* op = new KeyedProcessOperator(func, chainOutput, opConfig.getDescription());
            op->setup();
            op->setFlinkSavepointUnsupported(
                "OverAggregate (ProcTimeRangeBoundedPreceding) native state is not convertible by any "
                "existing savepoint adaptor");
            op->setDescription(opConfig.getDescription());
            LOG("Operator KeyedProcessOperator (over-range-bounded) address  " +
                std::to_string(reinterpret_cast<long>(op)));
            return static_cast<OneInputStreamOperator*>(op);
        } else if (
            opConfig.getDescription().contains("processFunction") &&
            (opConfig.getDescription()["processFunction"] == "RowTimeRowsUnboundedPrecedingFunction" ||
             opConfig.getDescription()["processFunction"] == "RowTimeRangeUnboundedPrecedingFunction" ||
             opConfig.getDescription()["processFunction"] == "RowTimeRowsBoundedPrecedingFunction" ||
             opConfig.getDescription()["processFunction"] == "RowTimeRangeBoundedPrecedingFunction")) {
            // OmniStream native OverAggregate v1 RowTime variants (unit-test
            // path): event-time ROWS/RANGE x BOUNDED/UNBOUNDED PRECEDING. The
            // four markers share one dispatch branch; each constructor fails
            // fast on a mismatching marker.
            KeyedProcessFunction<RowData*, RowData*, RowData*>* func = nullptr;
            const std::string marker = opConfig.getDescription()["processFunction"].get<std::string>();
            if (marker == "RowTimeRowsUnboundedPrecedingFunction") {
                func = new RowTimeRowsUnboundedPrecedingFunction(0l, opConfig.getDescription());
            } else if (marker == "RowTimeRangeUnboundedPrecedingFunction") {
                func = new RowTimeRangeUnboundedPrecedingFunction(0l, opConfig.getDescription());
            } else if (marker == "RowTimeRowsBoundedPrecedingFunction") {
                func = new RowTimeRowsBoundedPrecedingFunction(0l, opConfig.getDescription());
            } else {
                func = new RowTimeRangeBoundedPrecedingFunction(0l, opConfig.getDescription());
            }
            auto* op = new KeyedProcessOperator(func, chainOutput, opConfig.getDescription());
            op->setup();
            op->setFlinkSavepointUnsupported(
                "OverAggregate (RowTime) native state is not convertible by any existing savepoint adaptor");
            op->setDescription(opConfig.getDescription());
            LOG("Operator KeyedProcessOperator (over-rowtime, " + marker + ") address  " +
                std::to_string(reinterpret_cast<long>(op)));
            return static_cast<OneInputStreamOperator*>(op);
        } else if (RankProcessFunction* rankFunc = CreateRankFunction(opConfig.getDescription())) {
            auto* op = new KeyedProcessOperator(rankFunc, chainOutput, opConfig.getDescription());
            op->setup();
            ConfigureRankSavepoint(op, opConfig.getDescription());
            LOG("Operator Rank KeyedProcessOperator address  " + std::to_string(reinterpret_cast<long>(op)));
            return static_cast<OneInputStreamOperator*>(op);
        } else {
            GroupAggFunction* func = new GroupAggFunction(0l, opConfig.getDescription());
            auto* op = new KeyedProcessOperator(func, chainOutput, opConfig.getDescription());
            op->setup();
            auto opDescriptionJSON = opConfig.getDescription();
            const auto& accTypes = opDescriptionJSON["aggInfoList"]["accTypes"];
            bool hasRawAccType = false;
            for (const auto& type : accTypes) {
                if (type.get<std::string>().find("RAW") != std::string::npos) {
                    hasRawAccType = true;
                    break;
                }
            }
            op->setFlinkSavepointAdaptor(
                hasRawAccType ? FlinkSavepointAdaptorType::GroupAggAdaptor
                              : FlinkSavepointAdaptorType::OmniIsCompatible);
            op->setDescription(opDescriptionJSON);
            LOG("Operator KeyedProcessOperator address  " + std::to_string(reinterpret_cast<long>(op)));

            return static_cast<OneInputStreamOperator*>(op);
        }
    } else if (uniqueName == OPERATOR_NAME_SINK || uniqueName == OPERATOR_NAME_COLLECT_SINK) {
        nlohmann::json object;
        if (opConfig.getName() != "") {
            object["outputfile"] = "/tmp/" + opConfig.getName() + ".txt";
        } else {
            object["outputfile"] = "/tmp/sink.txt";
        }

        return static_cast<OneInputStreamOperator*>(new SinkOperator(object));
    } else if (uniqueName == OPERATOR_NAME_PROCESS_OPERATOR) {
        const nlohmann::json& description = opConfig.getDescription();
        // jobType: the task contains one or more tasks, and the type must be either stream, sql, or sql_stream.
        // taskType: the task contains one or more operators, and the type must be either stream, sql, or sql_stream.
        // operatorType: the operator type must be either stream or sql.
        if (description["operatorType"] == "stream") {
            ProcessOperator<Object*, Object*>* op;
            op = new ProcessOperator<Object*, Object*>(description, chainOutput, true);
            op->setup();
            LOG("Operator ProcessOperator address " + std::to_string(reinterpret_cast<long>(op)));
            return static_cast<OneInputStreamOperator*>(op);
        } else {
            // description["operatorType"] == "sql"
            LookupJoinRunner* runner = new LookupJoinRunner(description, chainOutput);
            auto op = new ProcessOperator<omnistream::VectorBatch*, omnistream::VectorBatch*>(
                runner, description, chainOutput, false);
            op->setup();
            LOG("Operator ProcessOperator address " + std::to_string(reinterpret_cast<long>(op)));
            return static_cast<OneInputStreamOperator*>(op);
        }
    } else if (uniqueName == OPERATOR_NAME_LOCAL_WINDOW_AGG) {
        const auto description = opConfig.getDescription();
        auto* op = new LocalSlicingWindowAggOperator(description, chainOutput);
        op->setup();
        configureSavepoint(op, "LocalWindowAgg", description, WindowAggSavepointCompatibility::forLocal());
        LOG("Operator LocalSlicingWindowAggOperator address " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (uniqueName == OPERATOR_NAME_GLOBAL_WINDOW_AGG) {
        const auto description = opConfig.getDescription();
        if (description.contains("nativeOperatorKind")) {
            if (description.at("nativeOperatorKind") != "WINDOW_DEDUPLICATE") {
                throw std::invalid_argument("Unknown SlicingWindowOperator nativeOperatorKind");
            }
            auto processor = std::make_unique<RowTimeWindowDeduplicateProcessor>(description, chainOutput);
            auto op = std::make_unique<SlicingWindowOperator<std::shared_ptr<RowData>, int64_t>>(
                std::move(processor), description);
            op->setup();
            op->setDescription(description);
            op->setFlinkSavepointUnsupported("WindowDeduplicate cross-engine savepoint is not supported");
            return static_cast<OneInputStreamOperator*>(op.release());
        } else if (description.contains("isWindowRank") && description["isWindowRank"].get<bool>()) {
            // Window TVF Top-N shares the SlicingWindowOperator TDD id with window
            // aggregation; the adapter overlay marks it with isWindowRank.
            auto processor = std::make_unique<WindowRankProcessor>(description, chainOutput);
            auto* op = new SlicingWindowOperator<std::shared_ptr<RowData>, int64_t>(std::move(processor), description);
            op->setup();
            op->setFlinkSavepointUnsupported(
                "WindowRank native 'window_rank' MapState<RowData, List<RowData>> serialization is not "
                "byte-compatible with the Flink state layout");
            LOG("Operator SlicingWindowOperator (window-rank) address  " + std::to_string(reinterpret_cast<long>(op)));
            return static_cast<OneInputStreamOperator*>(op);
        }
        auto processor = std::make_unique<AbstractWindowAggProcessor>(description, chainOutput);
        auto* op = new SlicingWindowOperator<std::shared_ptr<RowData>, int64_t>(std::move(processor), description);
        op->setup();
        configureSavepoint(
            op, "SlicingWindowAgg", description, WindowAggSavepointCompatibility::forSlicing(description));
        LOG("Operator SlicingWindowOperator address " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (opConfig.getUniqueName() == OPERATOR_NAME_GROUP_WINDOW_AGG) {
        const auto description = opConfig.getDescription();
        auto* op = new AggregateWindowOperator<std::shared_ptr<RowData>, TimeWindow>(description, chainOutput);
        op->setup();
        configureSavepoint(op, "GroupWindowAgg", description, WindowAggSavepointCompatibility::forGroup(description));
        LOG("Operator AggregateWindowOperator address " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (opConfig.getUniqueName() == OPERATOR_NAME_WINDOW_TABLE_FUNCTION) {
        const auto description = opConfig.getDescription();
        auto* op = new WindowTableFunctionOperator(description, chainOutput);
        // WindowTableFunction supports processing-time windows, which need a
        // ProcessingTimeService. This overload has no task to provide one, so fall
        // back to a standalone service (same as the no-task kafka source branch).
        op->setProcessingTimeService(new SystemProcessingTimeService());
        op->setup();
        op->setDescription(description);
        op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
        LOG("Operator WindowTableFunctionOperator address " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (uniqueName == OPERATOR_NAME_TEMPORAL_ROWTIME_JOIN) {
        auto* op = new TemporalRowTimeJoinOperator<std::shared_ptr<RowData>>(opConfig.getDescription(), chainOutput);
        op->setProcessingTimeService(new SystemProcessingTimeService());
        op->setup();
        op->setFlinkSavepointUnsupported("Temporal row-time join savepoint compatibility is not implemented");
        return static_cast<TwoInputStreamOperator*>(op);
    } else if (uniqueName == OPERATOR_NAME_TEMPORAL_PROCTIME_JOIN) {
        auto* op =
            new TemporalProcessTimeJoinOperator<std::shared_ptr<RowData>>(opConfig.getDescription(), chainOutput);
        op->setProcessingTimeService(new SystemProcessingTimeService());
        op->setup();
        op->setFlinkSavepointUnsupported("Temporal process-time join savepoint compatibility is not implemented");
        return static_cast<TwoInputStreamOperator*>(op);
    } else if (
        uniqueName == OPERATOR_NAME_WINDOW_INNER_JOIN || uniqueName == OPERATOR_NAME_WINDOW_LEFT_OUTER_JOIN ||
        uniqueName == OPERATOR_NAME_WINDOW_RIGHT_OUTER_JOIN || uniqueName == OPERATOR_NAME_WINDOW_FULL_OUTER_JOIN) {
        auto opDescriptionJSON = opConfig.getDescription();
        std::string joinType =
            opDescriptionJSON.contains("joinType") ? opDescriptionJSON["joinType"].get<std::string>() : "InnerJoin";
        WindowJoinOperator<std::shared_ptr<RowData>>* op = nullptr;
        if (joinType == "LeftOuterJoin") {
            op = new LeftOuterJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput, nullptr, nullptr);
        } else if (joinType == "RightOuterJoin") {
            op = new RightOuterJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput, nullptr, nullptr);
        } else if (joinType == "FullOuterJoin") {
            op = new FullOuterJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput, nullptr, nullptr);
        } else {
            op = new InnerJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput, nullptr, nullptr);
        }
        op->setup();
        LOG("Operator WindowJoinOperator address " + std::to_string(reinterpret_cast<long>(op)));

        // SP-INTEROP: 启用 WindowJoin 兼容适配器
        const FlinkSavepointAdaptorType adaptorType =
            omnistream::StreamingJoinSavepointUtil::getWindowJoinAdaptorType(opDescriptionJSON);
        if (adaptorType == FlinkSavepointAdaptorType::None) {
            op->setFlinkSavepointUnsupported(
                omnistream::StreamingJoinSavepointUtil::buildWindowJoinUnsupportedReason(opDescriptionJSON));
        } else {
            op->setDescription(opDescriptionJSON);
            op->setFlinkSavepointAdaptor(adaptorType);
        }
        return static_cast<TwoInputStreamOperator*>(op);
    } else if (uniqueName == OPERATOR_NAME_STREAM_CORRELATE) {
        auto* op = new StreamCorrelateOperator(opConfig.getDescription(), chainOutput);
        op->setup();
        return static_cast<OneInputStreamOperator*>(op);
    } else if (uniqueName == OPERATOR_NAME_ROW_TIME_INTERVAL_JOIN) {
        auto opDescriptionJSON = opConfig.getDescription();
        auto* op = new RowTimeIntervalJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput);
        op->setup();
        op->setDescription(opDescriptionJSON);
        op->setFlinkSavepointUnsupported("RowTimeIntervalJoin savepoints are unsupported");
        LOG("Operator RowTimeIntervalJoinOperator address " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<TwoInputStreamOperator*>(op);
    } else if (uniqueName == OPERATOR_NAME_KEYED_CO_PROCESS && IsProcTimeIntervalJoin(opConfig.getDescription())) {
        // Flink uses the runtime KeyedCoProcessOperator for processing-time interval joins. The
        // native dispatcher therefore has to identify the proc-time join from the description
        // marker and route it to the shared interval-join implementation.
        auto opDescriptionJSON = opConfig.getDescription();
        auto* op = new ProcTimeIntervalJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput);
        op->setProcessingTimeService(new SystemProcessingTimeService());
        op->setup();
        op->setDescription(opDescriptionJSON);
        // The interval-join cache value has no restore branch in HeapRestoreKVState yet, so a
        // compatible savepoint could pass the pre-check but fail on restore. Keep this in sync
        // with RowTimeIntervalJoin until restore is implemented and covered by tests.
        op->setFlinkSavepointUnsupported("ProcTimeIntervalJoin savepoints are unsupported");
        LOG("Operator ProcTimeIntervalJoinOperator address " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<TwoInputStreamOperator*>(op);
    } else if (uniqueName == OPERATOR_NAME_SINK_UPSERT_MATERIALIZER) {
        const auto description = opConfig.getDescription();
        auto* op = new SinkUpsertMaterializer<RowData*>(description, chainOutput);
        op->setup();
        op->setDescription(description);
        op->setFlinkSavepointUnsupported(
            "SinkUpsertMaterializer native state serialization is not byte-compatible with "
            "Flink 'values' List<RowData> state");
        LOG("Operator SinkUpsertMaterializer address " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else {
        THROW_LOGIC_EXCEPTION("Unknown operator " + uniqueName);
    }
}
/**
 * std::shared_ptr<OmniStreamTask> task is ressareve for futur.
 **/

StreamOperator* StreamOperatorFactory::createOperatorAndCollector(
    omnistream::OperatorPOD& opDesc, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<OmniStreamTask> task)
{
    auto operatorID = opDesc.getId();
    INFO_RELEASE("StreamOperatorFactory operatorID  :" << operatorID);

    if (operatorID == OPERATOR_NAME_STREAM_CALC) {
        return CreateStreamCalcOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_STREAM_JOIN) {
        return CreateStreamJoinOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_STREAM_SEMI_ANTI_JOIN) {
        return CreateStreamJoinOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_LOCAL_WINDOW_AGG) {
        return CreateLocalWindowAggOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_GLOBAL_WINDOW_AGG) {
        return CreateGlobalWindowAggOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_GROUP_WINDOW_AGG) {
        return CreateGroupWindowAggOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_WATERMARK_ASSIGNER) {
        // TODO: Idle timeout is currently set to 0, but might change depending on the config
        return CreateWatermarkAssignerOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_ROW_TIME_SORT || operatorID == OPERATOR_NAME_PROC_TIME_SORT) {
        auto description = nlohmann::json::parse(opDesc.getDescription());
        BaseTemporalSortOperator* op =
            operatorID == OPERATOR_NAME_ROW_TIME_SORT
                ? static_cast<BaseTemporalSortOperator*>(new RowTimeSortOperator(description, chainOutput))
                : static_cast<BaseTemporalSortOperator*>(new ProcTimeSortOperator(description, chainOutput));
        op->setProcessingTimeService(task->createProcessingTimeService());
        op->setup(std::move(task));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (operatorID == OPERATOR_NAME_KEYED_PROCESS_OPERATOR) {
        return CreateKeyedProcessOp(opDesc, chainOutput, task);
    } else if (
        operatorID == OPERATOR_NAME_SINK || operatorID == OPERATOR_NAME_COLLECT_SINK ||
        operatorID == OPERATOR_NAME_STREAM_SINK) {
        return CreateSinkOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_STREAM_SOURCE || operatorID == OPERATOR_NAME_SOURCE_OPERATOR) {
        return CreateSourceOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_STREAM_EXPAND) {
        return CreateStreamExpandOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_STREAMRECORDTIMESTAMPINSERTER) {
        return CreateTimestampInserterOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_PROCESS_OPERATOR) {
        return CreateProcessOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_CONSTRAINTENFORCER) {
        return CreateConstraintEnforcerOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_TEMPORAL_ROWTIME_JOIN) {
        auto description = nlohmann::json::parse(opDesc.getDescription());
        auto* op = new TemporalRowTimeJoinOperator<std::shared_ptr<RowData>>(description, chainOutput);
        op->setProcessingTimeService(task->createProcessingTimeService());
        op->setup(std::move(task));
        op->setFlinkSavepointUnsupported("Temporal row-time join savepoint compatibility is not implemented");
        return static_cast<TwoInputStreamOperator*>(op);
    } else if (operatorID == OPERATOR_NAME_TEMPORAL_PROCTIME_JOIN) {
        auto description = nlohmann::json::parse(opDesc.getDescription());
        auto* op = new TemporalProcessTimeJoinOperator<std::shared_ptr<RowData>>(description, chainOutput);
        op->setProcessingTimeService(task->createProcessingTimeService());
        op->setup(std::move(task));
        op->setFlinkSavepointUnsupported("Temporal process-time join savepoint compatibility is not implemented");
        return static_cast<TwoInputStreamOperator*>(op);
    } else if (
        operatorID == OPERATOR_NAME_WINDOW_INNER_JOIN || operatorID == OPERATOR_NAME_WINDOW_LEFT_OUTER_JOIN ||
        operatorID == OPERATOR_NAME_WINDOW_RIGHT_OUTER_JOIN || operatorID == OPERATOR_NAME_WINDOW_FULL_OUTER_JOIN) {
        return CreateWindowJoinOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_WINDOW_TABLE_FUNCTION) {
        return CreateWindowTableFunctionOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_SINK_UPSERT_MATERIALIZER) {
        return CreateSinkMaterializerOp(opDesc, chainOutput, task);
    } else if (operatorID == datastream::OPERATOR_NAME_FLATMAP) {
        return CreateFlatMapOp(opDesc, chainOutput);
    } else if (operatorID == datastream::OPERATOR_NAME_MAP) {
        return CreateMapOp(opDesc, chainOutput);
    } else if (operatorID == datastream::OPERATOR_NAME_REDUCE) {
        return CreateReduceOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_FILTER) {
        return CreateFilterOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_SINK_WRITER) {
        auto processingTimeService = task->createProcessingTimeService();
        return CreateSinkWriterOp(opDesc, chainOutput, task, processingTimeService);
    } else if (operatorID == OPERATOR_NAME_COMMIT_OPERATOR) {
        auto processingTimeService = task->createProcessingTimeService();
        return CreateCommitOp(opDesc, chainOutput, task, processingTimeService);
    } else if (operatorID == OPERATOR_NAME_STREAMING_FILE_WRITER) {
        return CreateStreamingFileWriterOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_PARTITION_COMMITTER) {
        return CreatePartitionCommitterOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_KEYED_CO_PROCESS) {
        // Flink plans processing-time interval joins on the generic KeyedCoProcessOperator. The
        // operator class is TM-visible, so the native side identifies the interval join from the
        // JSON description marker instead of from a dedicated planner operator class.
        if (IsProcTimeIntervalJoin(opDesc.getDescription())) {
            return CreateProcTimeIntervalJoinOp(opDesc, chainOutput, task);
        }
        return CreateKeyedCoProcessOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_STREAM_CORRELATE) {
        return CreateStreamCorrelateOp(opDesc, chainOutput, task);
    } else if (operatorID == OPERATOR_NAME_ROW_TIME_INTERVAL_JOIN) {
        return CreateRowTimeIntervalJoinOp(opDesc, chainOutput, task);
    } else {
        return nullptr;
    }
}

StreamOperator* StreamOperatorFactory::CreateStreamCalcOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto* execCalc = new StreamCalcBatch(opDescriptionJSON, chainOutput);
    execCalc->setup(std::move(task));
    execCalc->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);

    LOG("Operator StreamCalc address  " + std::to_string(reinterpret_cast<long>(execCalc)));
    return static_cast<OneInputStreamOperator*>(execCalc);
}

StreamOperator* StreamOperatorFactory::CreateStreamJoinOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    // Route semi/anti (EXISTS/NOT EXISTS) to StreamingSemiAntiJoinOperator by joinType.
    std::string joinType =
        opDescriptionJSON.contains("joinType") ? opDescriptionJSON["joinType"].get<std::string>() : "InnerJoin";
    if (joinType == "LeftSemiJoin" || joinType == "LeftAntiJoin") {
        LOG("Generating StreamingSemiAntiJoinOperator...");
        auto* op = new StreamingSemiAntiJoinOperator<RowData*>(opDescriptionJSON, chainOutput);
        op->setup(std::move(task));
        return static_cast<TwoInputStreamOperator*>(op);
    }
    LOG("Generating StreamingJoinOperator...");
    auto* op = new StreamingJoinOperator<RowData*>(opDescriptionJSON, chainOutput);
    op->setup(std::move(task));
    // SP-INTEROP: StreamingJoin 的 compatible Adaptor 按当前真实算子 description 分类，
    // 范围外 Join 仍设置 None + reason，在 compatible 保存/恢复时 fail fast，避免静默产出空/错误 SP。
    op->setDescription(opDescriptionJSON);
    const FlinkSavepointAdaptorType adaptorType =
        omnistream::StreamingJoinSavepointUtil::getAdaptorType(opDescriptionJSON);
    if (adaptorType == FlinkSavepointAdaptorType::None) {
        op->setFlinkSavepointUnsupported(
            omnistream::StreamingJoinSavepointUtil::buildUnsupportedReason(opDescriptionJSON));
    } else {
        op->setFlinkSavepointAdaptor(adaptorType);
    }
    return static_cast<TwoInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateLocalWindowAggOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto* op = new LocalSlicingWindowAggOperator(opDescriptionJSON, chainOutput);
    op->setup(std::move(task));
    configureSavepoint(op, "LocalWindowAgg", opDescriptionJSON, WindowAggSavepointCompatibility::forLocal());
    LOG("Operator LocalSlicingWindowAggOperator address " + std::to_string(reinterpret_cast<long>(op)));
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateGlobalWindowAggOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    if (opDescriptionJSON.contains("nativeOperatorKind")) {
        if (opDescriptionJSON.at("nativeOperatorKind") != "WINDOW_DEDUPLICATE") {
            throw std::invalid_argument("Unknown SlicingWindowOperator nativeOperatorKind");
        }
        auto processor = std::make_unique<RowTimeWindowDeduplicateProcessor>(opDescriptionJSON, chainOutput);
        auto op = std::make_unique<SlicingWindowOperator<std::shared_ptr<RowData>, int64_t>>(
            std::move(processor), opDescriptionJSON);
        if (task != nullptr) {
            op->setProcessingTimeService(task->createProcessingTimeService());
            op->setup(std::move(task));
        } else {
            op->setup();
        }
        op->setDescription(opDescriptionJSON);
        op->setFlinkSavepointUnsupported("WindowDeduplicate cross-engine savepoint is not supported");
        return static_cast<OneInputStreamOperator*>(op.release());
    }
    auto processingTimeService = task->createProcessingTimeService();
    if (opDescriptionJSON.contains("isWindowRank") && opDescriptionJSON["isWindowRank"].get<bool>()) {
        // Window TVF Top-N shares the SlicingWindowOperator TDD id with window
        // aggregation; the adapter overlay marks it with isWindowRank.
        auto processor = std::make_unique<WindowRankProcessor>(opDescriptionJSON, chainOutput);
        auto* op =
            new SlicingWindowOperator<std::shared_ptr<RowData>, int64_t>(std::move(processor), opDescriptionJSON);
        op->setProcessingTimeService(processingTimeService);
        op->setup(std::move(task));
        op->setFlinkSavepointUnsupported(
            "WindowRank native 'window_rank' MapState<RowData, List<RowData>> serialization is not "
            "byte-compatible with the Flink state layout");
        LOG("Operator SlicingWindowOperator (window-rank) address  " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    }
    auto processor = std::make_unique<AbstractWindowAggProcessor>(opDescriptionJSON, chainOutput);
    auto* op = new SlicingWindowOperator<std::shared_ptr<RowData>, int64_t>(std::move(processor), opDescriptionJSON);
    op->setProcessingTimeService(processingTimeService);
    op->setup(std::move(task));
    configureSavepoint(
        op, "SlicingWindowAgg", opDescriptionJSON, WindowAggSavepointCompatibility::forSlicing(opDescriptionJSON));
    LOG("Operator SlicingWindowOperator address  " + std::to_string(reinterpret_cast<long>(op)));
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateGroupWindowAggOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto* op = new AggregateWindowOperator<std::shared_ptr<RowData>, TimeWindow>(opDescriptionJSON, chainOutput);
    auto processingTimeService = task->createProcessingTimeService();
    op->setProcessingTimeService(processingTimeService);
    op->setup(std::move(task));
    configureSavepoint(
        op, "GroupWindowAgg", opDescriptionJSON, WindowAggSavepointCompatibility::forGroup(opDescriptionJSON));
    LOG("Operator AggregateWindowOperator address " + std::to_string(reinterpret_cast<long>(op)));
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateWatermarkAssignerOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto processingTimeService = task->createProcessingTimeService();
    auto* watermarkAssignerOperator = new WatermarkAssignerOperator(
        chainOutput,
        opDescriptionJSON["rowtimeFieldIndex"],
        opDescriptionJSON["intervalSecond"],
        opDescriptionJSON.value("idleTimeout", int64_t{0}),
        processingTimeService);
    bool splitWaterMark = task->env()->taskConfiguration().GetSplitWatermark();
    watermarkAssignerOperator->setSplitWaterMark(
        splitWaterMark, task->env()->jobConfiguration().getAutoWatermarkInterval());
    INFO_RELEASE("should do splitWaterMark : " << splitWaterMark);
    // SP-INTEROP: WatermarkAssigner 为无 managed state 的辅助节点，设 OmniIsCompatible。
    watermarkAssignerOperator->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
    return static_cast<OneInputStreamOperator*>(watermarkAssignerOperator);
}

StreamOperator* StreamOperatorFactory::CreateKeyedProcessOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    LOG("opDesc.getName: " << opConfig.getName());
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);

    const auto dedupKind = ClassifyDeduplicate(opDescriptionJSON, opConfig.getName());
    if (dedupKind != ProcTimeDedupKind::None) {
        return CreateDeduplicateOp(dedupKind, opDescriptionJSON, chainOutput, std::move(task));
    } else if (RankProcessFunction* rankFunc = CreateRankFunction(opDescriptionJSON)) {
        LOG("Rank processFunction description: " << opConfig.getDescription());
        auto* op = new KeyedProcessOperator(rankFunc, chainOutput, opDescriptionJSON);
        op->setup(std::move(task));
        ConfigureRankSavepoint(op, opDescriptionJSON);
        LOG("Operator Rank KeyedProcessOperator address  " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (
        opDescriptionJSON.contains("processFunction") &&
        opDescriptionJSON["processFunction"] == "GroupTableAggregateFunction") {
        // Table aggregate (Top2 whitelist point-name dispatch). Scheme A, Flink state
        // parity: all persistent state is the operator's accState ValueState<RowData>
        // [first, second] -- the same shape the Flink codegen Top2 handler persists.
        // Savepoint adaptor wiring stays marked unsupported pending the team's
        // savepoint-adaptor review (the state shape itself is engine-compatible).
        GroupTableAggregateFunction* func = new GroupTableAggregateFunction(0l, opDescriptionJSON);
        auto* op = new KeyedProcessOperator(func, chainOutput, opDescriptionJSON);
        op->setup(std::move(task));
        op->setFlinkSavepointUnsupported(
            "GroupTableAggregateFunction v1: savepoint restore from Flink-native format is not supported yet");
        op->setDescription(opDescriptionJSON);
        LOG("Operator KeyedProcessOperator address  " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (
        opDescriptionJSON.contains("processFunction") &&
        opDescriptionJSON["processFunction"] == "ProcTimeUnboundedPrecedingFunction") {
        // OmniStream native OverAggregate v1: processing-time unbounded
        // preceding window (prefix aggregation). The description is emitted by
        // the OmniAdaptor StreamExecOverAggregate patch, which only writes
        // this processFunction for whitelisted plans (SUM/COUNT/MAX/MIN over
        // a proc-time unbounded frame); everything else stays on the Java path.
        LOG("ProcTimeUnboundedPrecedingFunction description: " << opConfig.getDescription());
        ProcTimeUnboundedPrecedingFunction* func = new ProcTimeUnboundedPrecedingFunction(0l, opDescriptionJSON);
        auto* op = new KeyedProcessOperator(func, chainOutput, opDescriptionJSON);
        // 2026-12-17 e2e hs_err: the over KeyedProcessOperator branches never
        // wired an operator-level processing time service, so
        // AbstractStreamOperator::initializeState handed a null service to
        // InternalTimeServiceManager and every InternalTimerServiceImpl got a
        // null processingTimeService (currentProcessingTime() SIGSEGVs, timers
        // never schedule). Wire it like every other timer family in this
        // factory (GroupWindowAgg / SlicingWindow / WindowRank branches).
        op->setProcessingTimeService(
            task != nullptr ? task->createProcessingTimeService() : new SystemProcessingTimeService());
        op->setup(std::move(task));
        // SP-INTEROP: no savepoint adaptor converts the over-aggregate state yet.
        op->setFlinkSavepointUnsupported(
            "OverAggregate (ProcTimeUnboundedPreceding) native state is not convertible by any "
            "existing savepoint adaptor");
        op->setDescription(opDescriptionJSON);
        LOG("Operator KeyedProcessOperator address  " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (
        opDescriptionJSON.contains("processFunction") &&
        opDescriptionJSON["processFunction"] == "UpdatableTopNFunction") {
        // Streaming Rank under the UpdateFastStrategy (append-only input, unique key
        // contains the partition key, sort monotonicity holds).
        LOG("UpdatableTopNFunction description: " << opConfig.getDescription());
        AbstractTopNFunction<RowData*>* func = new UpdatableTopNFunction<RowData*>(opDescriptionJSON);
        auto* op = new KeyedProcessOperator(func, chainOutput, opDescriptionJSON);
        op->setup(std::move(task));
        // SP-INTEROP: no savepoint adaptor converts the "data-state-with-update" MapState
        // yet; the native wire format matches Flink's Tuple2<RowData,Integer> serializer
        // but the savepoint conversion path is unaudited.
        op->setFlinkSavepointUnsupported("UpdatableTopN state is not convertible by any existing savepoint adaptor");
        op->setDescription(opDescriptionJSON);
        LOG("Operator KeyedProcessOperator address  " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (
        opDescriptionJSON.contains("processFunction") &&
        opDescriptionJSON["processFunction"] == "ProcTimeRowsBoundedPrecedingFunction") {
        // OmniStream native OverAggregate v1 ROWS-bounded variant:
        // processing-time ROWS BETWEEN <n> PRECEDING AND CURRENT ROW. The
        // description is emitted by the OmniAdaptor StreamExecOverAggregate
        // patch only for whitelisted plans (precedingOffset > 0, SUM/COUNT/
        // MAX/MIN); everything else stays on the Java path.
        LOG("ProcTimeRowsBoundedPrecedingFunction description: " << opConfig.getDescription());
        ProcTimeRowsBoundedPrecedingFunction* func = new ProcTimeRowsBoundedPrecedingFunction(0l, opDescriptionJSON);
        auto* op = new KeyedProcessOperator(func, chainOutput, opDescriptionJSON);
        // Same wiring as the unbounded branch above: the internal timer
        // service must hold a live ProcessingTimeService (the function's
        // wall-clock read only covers bucketing, not timer scheduling).
        op->setProcessingTimeService(
            task != nullptr ? task->createProcessingTimeService() : new SystemProcessingTimeService());
        op->setup(std::move(task));
        // SP-INTEROP: no savepoint adaptor converts the over-aggregate state yet.
        op->setFlinkSavepointUnsupported(
            "OverAggregate (ProcTimeRowsBoundedPreceding) native state is not convertible by any "
            "existing savepoint adaptor");
        op->setDescription(opDescriptionJSON);
        LOG("Operator KeyedProcessOperator address  " << std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (
        opDescriptionJSON.contains("processFunction") &&
        (opDescriptionJSON["processFunction"] == "RowTimeRowsUnboundedPrecedingFunction" ||
         opDescriptionJSON["processFunction"] == "RowTimeRangeUnboundedPrecedingFunction" ||
         opDescriptionJSON["processFunction"] == "RowTimeRowsBoundedPrecedingFunction" ||
         opDescriptionJSON["processFunction"] == "RowTimeRangeBoundedPrecedingFunction")) {
        // OmniStream native OverAggregate v1 RowTime variants: event-time
        // ROWS/RANGE x BOUNDED/UNBOUNDED PRECEDING, driven by event-time
        // timers (watermark). The description is emitted by the OmniAdaptor
        // StreamExecOverAggregate patch only for whitelisted plans
        // (TIMESTAMP(3) order key, SUM/COUNT/MAX/MIN); everything else stays
        // on the Java path.
        LOG("RowTime over description: " << opConfig.getDescription());
        KeyedProcessFunction<RowData*, RowData*, RowData*>* func = nullptr;
        const std::string marker = opDescriptionJSON["processFunction"].get<std::string>();
        if (marker == "RowTimeRowsUnboundedPrecedingFunction") {
            func = new RowTimeRowsUnboundedPrecedingFunction(0l, opDescriptionJSON);
        } else if (marker == "RowTimeRangeUnboundedPrecedingFunction") {
            func = new RowTimeRangeUnboundedPrecedingFunction(0l, opDescriptionJSON);
        } else if (marker == "RowTimeRowsBoundedPrecedingFunction") {
            func = new RowTimeRowsBoundedPrecedingFunction(0l, opDescriptionJSON);
        } else {
            func = new RowTimeRangeBoundedPrecedingFunction(0l, opDescriptionJSON);
        }
        auto* op = new KeyedProcessOperator(func, chainOutput, opDescriptionJSON);
        op->setup(std::move(task));
        // SP-INTEROP: no savepoint adaptor converts the over-aggregate state yet.
        op->setFlinkSavepointUnsupported(
            "OverAggregate (" + marker + ") native state is not convertible by any existing savepoint adaptor");
        op->setDescription(opDescriptionJSON);
        LOG("Operator KeyedProcessOperator address  " << std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (
        opDescriptionJSON.contains("processFunction") &&
        opDescriptionJSON["processFunction"] == "ProcTimeRangeBoundedPrecedingFunction") {
        // OmniStream native OverAggregate v1 RANGE-bounded variant:
        // processing-time RANGE BETWEEN <interval> PRECEDING AND CURRENT
        // ROW. The description is emitted by the OmniAdaptor
        // StreamExecOverAggregate patch only for whitelisted plans
        // (precedingTimeBoundary > 0 milliseconds, SUM/COUNT/MAX/MIN);
        // everything else stays on the Java path. Timer-driven: the state
        // is drained in onTimer (needs the timer service wired in
        // KeyedProcessOperator, which this branch's operator relies on).
        LOG("ProcTimeRangeBoundedPrecedingFunction description: " << opConfig.getDescription());
        ProcTimeRangeBoundedPrecedingFunction* func = new ProcTimeRangeBoundedPrecedingFunction(0l, opDescriptionJSON);
        auto* op = new KeyedProcessOperator(func, chainOutput, opDescriptionJSON);
        // Same wiring as the two branches above. This variant is
        // timer-driven by design (processElement only buffers, onTimer
        // drains): without a live service the first batch reaching
        // processBatch dies in InternalTimerServiceImpl::currentProcessingTime
        // on the null processingTimeService (12.17 e2e hs_err SIGSEGV, TM
        // process lost) -- and even without the crash the +1ms bucket timers
        // could never fire, so the operator would emit nothing.
        op->setProcessingTimeService(
            task != nullptr ? task->createProcessingTimeService() : new SystemProcessingTimeService());
        op->setup(std::move(task));
        // SP-INTEROP: no savepoint adaptor converts the over-aggregate state yet.
        op->setFlinkSavepointUnsupported(
            "OverAggregate (ProcTimeRangeBoundedPreceding) native state is not convertible by any "
            "existing savepoint adaptor");
        op->setDescription(opDescriptionJSON);
        LOG("Operator KeyedProcessOperator address  " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else {
        LOG("KeyedProcessOperator has no matching processFunction/isRowtime; falling back to GroupAggFunction. "
            "description: "
            << opConfig.getDescription());
        GroupAggFunction* func = new GroupAggFunction(0l, opDescriptionJSON);
        auto* op = new KeyedProcessOperator(func, chainOutput, opDescriptionJSON);
        op->setup(std::move(task));
        // GroupAggFunction 在初始化时会过滤掉包含 "RAW" 的 accType（对应基于 DataView 的累加器）。
        // 仅当原始 accTypes 中存在 RAW 类型时，才需要 GroupAggAdaptor 来处理 RAW 占位与
        // DataView keyed state 的 savepoint 转换；否则 Omni 原生格式即可与 Flink 兼容。
        const auto& accTypes = opDescriptionJSON["aggInfoList"]["accTypes"];
        bool hasRawAccType = false;
        for (const auto& type : accTypes) {
            if (type.get<std::string>().find("RAW") != std::string::npos) {
                hasRawAccType = true;
                break;
            }
        }
        op->setFlinkSavepointAdaptor(
            hasRawAccType ? FlinkSavepointAdaptorType::GroupAggAdaptor : FlinkSavepointAdaptorType::OmniIsCompatible);
        op->setDescription(opDescriptionJSON);
        LOG("Operator KeyedProcessOperator address  " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    }
    return nullptr;
}

StreamOperator* StreamOperatorFactory::CreateSinkOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    const char* env = std::getenv("WRITE_TO_FILE");
    opDescriptionJSON["outputfile"] = (env && std::string(env) == "TRUE") ? std::string("/tmp/flink_output.txt") : "";
    auto* op = new SinkOperator(opDescriptionJSON);
    // SP-INTEROP: SinkOperator 无 managed keyed state，Omni 原生格式即为 Flink 兼容。
    op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
    op->setup(std::move(task));
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateSourceOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    std::string format = opDescriptionJSON["format"];
    auto operatorType = opConfig.getOperatorType(); // 0(NULL), 1(SQL), 2(STREAM)
    if (operatorType == Type_o::STREAM) {
        if (format == "kafka") {
            auto description = opConfig.getDescription();
            nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
            // create kafka source
            std::shared_ptr<KafkaSource> source = std::make_shared<KafkaSource>(opDescriptionJSON, false);
            ProcessingTimeService* timeService =
                task != nullptr ? task->createProcessingTimeService() : new SystemProcessingTimeService();
            auto* op = new SourceOperator(chainOutput, opDescriptionJSON, source, timeService);
            op->setup(std::move(task));
            LOG("Operator SourceOperator address " + std::to_string(reinterpret_cast<long>(op)));
            return op;
        } else {
            auto* source = new omnistream::StreamSource<Object>(chainOutput, opDescriptionJSON, true);
            source->setup(std::move(task));
            return static_cast<StreamOperator*>(source);
        }
    } else if (operatorType == Type_o::SQL) {
        // operatorType == "sql"
        if (format == "csv") {
            std::vector<DataTypeId> fields;
            std::vector<int32_t> scales;
            std::vector<int32_t> precisions;
            std::regex decimalPattern(R"(DECIMAL\d*\((\d+),\s*(\d+)\))");
            std::smatch match;
            for (auto& field : opDescriptionJSON["fields"]) {
                std::string typeStr = field["type"];
                const auto typeName = typeStr.substr(0, typeStr.find_first_of("( "));
                const bool binary = typeName == "BINARY" || typeName == "VARBINARY" || typeName == "BYTES";
                DataTypeId typeId = binary ? DataTypeId::OMNI_VARBINARY : LogicalType::flinkTypeToOmniTypeId(typeStr);
                fields.push_back(typeId);
                if (std::regex_search(typeStr, match, decimalPattern)) {
                    precisions.push_back(std::stoi(match[1].str()));
                    scales.push_back(std::stoi(match[2].str()));
                } else if (typeId == DataTypeId::OMNI_DECIMAL64) {
                    precisions.push_back(omniruntime::type::DECIMAL64_DEFAULT_PRECISION);
                    scales.push_back(omniruntime::type::DECIMAL64_DEFAULT_SCALE);
                } else if (typeId == DataTypeId::OMNI_DECIMAL128) {
                    precisions.push_back(omniruntime::type::DECIMAL128_DEFAULT_PRECISION);
                    scales.push_back(omniruntime::type::DECIMAL128_DEFAULT_SCALE);
                } else {
                    precisions.push_back(0);
                    scales.push_back(0);
                }
            }
            omnistream::csv::CsvSchema schema(fields);
            schema.setIgnoreParseErrors(opDescriptionJSON.value("ignoreParseErrors", false));
            schema.setScales(scales);
            schema.setPrecisions(precisions);
            if (opDescriptionJSON.contains("nullValue") && !opDescriptionJSON["nullValue"].is_null()) {
                schema.setNullValue(opDescriptionJSON["nullValue"]);
            }

            std::vector<int> csvSelectFieldToProjectFieldMapping =
                opDescriptionJSON["csvSelectFieldToProjectFieldMapping"];
            std::vector<int> csvSelectFieldToCsvFieldMapping = opDescriptionJSON["csvSelectFieldToCsvFieldMapping"];
            std::vector<int> oneMap;
            oneMap.resize(csvSelectFieldToProjectFieldMapping.size());
            for (size_t i = 0; i < csvSelectFieldToProjectFieldMapping.size(); i++) {
                oneMap[csvSelectFieldToProjectFieldMapping[i]] = csvSelectFieldToCsvFieldMapping[i];
            }
            // use small batch size for testing
            constexpr int batchSize = 1000;
            auto csvInputFormat =
                new omnistream::csv::CsvInputFormat<omnistream::VectorBatch>(schema, batchSize, oneMap);
            constexpr int fileLength = 100000;
            InputSplit* inputSplit = new InputSplit(opDescriptionJSON["filePath"], 0, fileLength);

            auto* func = new InputFormatSourceFunction<omnistream::VectorBatch>(csvInputFormat, inputSplit);

            auto* source = new StreamSource<omnistream::VectorBatch>(func, chainOutput, false);
            source->setup(std::move(task));
            // SP-INTEROP: StreamSource 无 managed keyed state，Omni 原生格式即为 Flink 兼容。
            source->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
            return static_cast<StreamOperator*>(source);
        } else if (format == "values") {
            auto* func = new ValuesSourceFunction(opDescriptionJSON);
            auto* source = new StreamSource<omnistream::VectorBatch>(func, chainOutput, false);
            source->setup(std::move(task));
            source->setDescription(opDescriptionJSON);
            // SP-INTEROP: VALUES 源与 csv/nexmark 源一致，无 managed keyed state，
            // Omni 原生格式即为 Flink 兼容。
            // VALUES is stateless, exactly like Flink's ValuesInputFormat source: no operator
            // state, no keyed state, no CheckpointedFunction. In a Flink-compatible savepoint
            // this operator must contribute NO state entry. Restore must reconstruct the source
            // and replay all tuples from the beginning. If state is ever added here, remove
            // OmniIsCompatible and implement a dedicated adaptor.
            source->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
            return static_cast<StreamOperator*>(source);
        } else if (format == "nexmark") {
            int batchSize = opDescriptionJSON["batchSize"];
            BatchEventDeserializer* eventDeserializer = new BatchEventDeserializer(batchSize);
            auto typeInfo = TypeInfoFactory::createTypeInfo("String");
            // In NexmarkConfiguration, all values have been set to their default value
            NexmarkConfiguration nexmarkConfig(opDescriptionJSON);
            GeneratorConfig config{nexmarkConfig};

            auto* func = new NexmarkSourceFunction<omnistream::VectorBatch>(config, eventDeserializer, typeInfo);
            auto* source = new StreamSource<omnistream::VectorBatch>(func, chainOutput, false);
            source->setup(std::move(task));
            source->setDescription(opDescriptionJSON);
            // SP-INTEROP: StreamSource 无 managed keyed state，Omni 原生格式即为 Flink 兼容。
            source->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
            return static_cast<StreamOperator*>(source);
        } else if (format == "joinSource") {
            // In JoinSource, all values have been set to their default value
            JoinSource* func = new JoinSource(opDescriptionJSON);
            auto* source = new StreamSource<omnistream::VectorBatch>(func, chainOutput, false);
            source->setup(std::move(task));
            source->setDescription(opDescriptionJSON);
            // SP-INTEROP: StreamSource 无 managed keyed state，Omni 原生格式即为 Flink 兼容。
            source->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
            return static_cast<StreamOperator*>(source);
        } else if (format == "kafka") {
            auto description = opConfig.getDescription();
            nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
            // create kafka source
            std::shared_ptr<KafkaSource> source = std::make_shared<KafkaSource>(opDescriptionJSON, true);
            ProcessingTimeService* timeService = task->createProcessingTimeService();
            auto* op = new SourceOperator(chainOutput, opDescriptionJSON, source, timeService);
            op->setup(std::move(task));
            if (opDescriptionJSON.value("upsertMode", false)) {
                op->setFlinkSavepointUnsupported("Upsert Kafka source savepoints are unsupported");
                return op;
            }
            // SP-INTEROP: SourceOperator 无 managed keyed state，Omni 原生格式即为 Flink 兼容。
            op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
            LOG("Operator SourceOperator address " + std::to_string(reinterpret_cast<long>(op)));
            return op;
        } else {
            NOT_IMPL_EXCEPTION;
        }
    } else {
        THROW_LOGIC_EXCEPTION("createOperator: invalid operatorType");
    }
}

StreamOperator* StreamOperatorFactory::CreateStreamCorrelateOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = nlohmann::json::parse(opConfig.getDescription());
    auto* op = new StreamCorrelateOperator(description, chainOutput);
    op->setup(std::move(task));
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateStreamExpandOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto* execExpand = new StreamExpand(opDescriptionJSON, chainOutput);
    execExpand->setup(std::move(task));
    // SP-INTEROP: StreamExpand 为无 managed state 的投影算子，与 StreamCalc 同类，设 OmniIsCompatible。
    execExpand->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
    LOG("Operator StreamExpand address  " + std::to_string(reinterpret_cast<long>(execExpand)));
    return static_cast<OneInputStreamOperator*>(execExpand);
}

StreamOperator* StreamOperatorFactory::CreateTimestampInserterOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    LOG("create StreamRecordTimestampInserterOperator");
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    nlohmann::json object;
    object["outputfile"] = "/tmp/flink_output.txt";
    auto* op = new TimeStampInserterSinkOperator(object, chainOutput, opDescriptionJSON);
    // SP-INTEROP: TimeStampInserter 无 managed keyed state，Omni 原生格式即为 Flink 兼容。
    op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateProcessOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    const nlohmann::json& opDescriptionJSON = nlohmann::json::parse(description);
    auto operatorType = opConfig.getOperatorType(); // 0(NULL), 1(SQL), 2(STREAM)
    if (operatorType == Type_o::STREAM) {
        auto op = new ProcessOperator<Object*, Object*>(opDescriptionJSON, chainOutput, true);
        op->setup(std::move(task));
        LOG("Operator ProcessOperator address " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else if (operatorType == Type_o::SQL) {
        LookupJoinRunner* runner = new LookupJoinRunner(opDescriptionJSON, chainOutput);
        auto op = new ProcessOperator<omnistream::VectorBatch*, omnistream::VectorBatch*>(
            runner, opDescriptionJSON, chainOutput, false);
        op->setup(std::move(task));
        LOG("Operator ProcessOperator address " + std::to_string(reinterpret_cast<long>(op)));
        return static_cast<OneInputStreamOperator*>(op);
    } else {
        THROW_LOGIC_EXCEPTION("CreateProcessOp: invalid operatorType");
    }
}

StreamOperator* StreamOperatorFactory::CreateConstraintEnforcerOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto* op = new ConstraintEnforcer(chainOutput);
    LOG("Operator ConstraintEnforcer address " + std::to_string(reinterpret_cast<long>(op)));
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateWindowJoinOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    std::string joinType =
        opDescriptionJSON.contains("joinType") ? opDescriptionJSON["joinType"].get<std::string>() : "InnerJoin";
    WindowJoinOperator<std::shared_ptr<RowData>>* op = nullptr;
    if (joinType == "LeftOuterJoin") {
        op = new LeftOuterJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput, nullptr, nullptr);
    } else if (joinType == "RightOuterJoin") {
        op = new RightOuterJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput, nullptr, nullptr);
    } else if (joinType == "FullOuterJoin") {
        op = new FullOuterJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput, nullptr, nullptr);
    } else {
        op = new InnerJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput, nullptr, nullptr);
    }
    op->setup(std::move(task));
    // SP-INTEROP: 启用 WindowJoin 兼容适配器
    const FlinkSavepointAdaptorType adaptorType =
        omnistream::StreamingJoinSavepointUtil::getWindowJoinAdaptorType(opDescriptionJSON);
    if (adaptorType == FlinkSavepointAdaptorType::None) {
        op->setFlinkSavepointUnsupported(
            omnistream::StreamingJoinSavepointUtil::buildWindowJoinUnsupportedReason(opDescriptionJSON));
    } else {
        op->setDescription(opDescriptionJSON);
        op->setFlinkSavepointAdaptor(adaptorType);
    }
    LOG("Operator WindowJoinOperator address " + std::to_string(reinterpret_cast<long>(op)));
    return static_cast<TwoInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateRowTimeIntervalJoinOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto* op = new RowTimeIntervalJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput);
    op->setup(std::move(task));
    op->setDescription(opDescriptionJSON);
    op->setFlinkSavepointUnsupported("RowTimeIntervalJoin savepoints are unsupported");
    LOG("Operator RowTimeIntervalJoinOperator address " + std::to_string(reinterpret_cast<long>(op)));
    return static_cast<TwoInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateProcTimeIntervalJoinOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto* op = new ProcTimeIntervalJoinOperator<std::shared_ptr<RowData>>(opDescriptionJSON, chainOutput);
    // Processing-time interval join needs the task's processing clock before initializeState().
    // The DataStream/legacy path may pass a null task, so fall back to a standalone clock.
    op->setProcessingTimeService(
        task != nullptr ? task->createProcessingTimeService() : new SystemProcessingTimeService());
    op->setup(std::move(task));
    op->setDescription(opDescriptionJSON);
    // The interval-join cache value has no restore branch in HeapRestoreKVState yet, so a
    // compatible savepoint could pass the pre-check but fail on restore. Keep this in sync
    // with RowTimeIntervalJoin until restore is implemented and covered by tests.
    op->setFlinkSavepointUnsupported("ProcTimeIntervalJoin savepoints are unsupported");
    LOG("Operator ProcTimeIntervalJoinOperator address " + std::to_string(reinterpret_cast<long>(op)));
    return static_cast<TwoInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateWindowTableFunctionOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto* op = new WindowTableFunctionOperator(opDescriptionJSON, chainOutput);
    // WindowTableFunction is stateless. Processing time (if any) is served by this service.
    auto* processingTimeService = task->createProcessingTimeService();
    op->setProcessingTimeService(processingTimeService);
    op->setup(std::move(task));
    op->setDescription(opDescriptionJSON);
    op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
    LOG("Operator WindowTableFunctionOperator address " + std::to_string(reinterpret_cast<long>(op)));
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateSinkMaterializerOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    // Standalone TableStreamOperator like Flink's SinkUpsertMaterializer (extends
    // TableStreamOperator<RowData> implements OneInputStreamOperator); the keyed
    // state backend is wired by AbstractStreamOperator::initializeState with the
    // key serializer from the operator chain descriptor (sink primary key).
    auto* op = new SinkUpsertMaterializer<RowData*>(opDescriptionJSON, chainOutput);
    op->setup(std::move(task));
    op->setDescription(opDescriptionJSON);
    // SP-INTEROP: native 状态序列化与 Flink "values" List<RowData> 的字节级兼容性未验证。
    op->setFlinkSavepointUnsupported(
        "SinkUpsertMaterializer native state serialization is not byte-compatible with "
        "Flink 'values' List<RowData> state");
    LOG("Operator SinkUpsertMaterializer address " + std::to_string(reinterpret_cast<long>(op)));
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateMapOp(
    omnistream::OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto operatorType = opConfig.getOperatorType(); // 0(NULL), 1(SQL), 2(STREAM)
    if (operatorType == Type_o::STREAM) {
        auto* mapOp = new datastream::StreamMap<Object, Object*>(chainOutput, opDescriptionJSON, true);
        return static_cast<OneInputStreamOperator*>(mapOp);
    } else if (operatorType == Type_o::SQL) {
        NOT_IMPL_EXCEPTION;
    } else {
        THROW_LOGIC_EXCEPTION("createOperator: invalid operatorType");
    }
}

StreamOperator* StreamOperatorFactory::CreateFilterOp(
    omnistream::OperatorPOD& opConfig,
    WatermarkGaugeExposingOutput* chainOutput,
    std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto operatorType = opConfig.getOperatorType(); // 0(NULL), 1(SQL), 2(STREAM)
    if (operatorType == Type_o::STREAM) {
        auto* filterOp = new datastream::StreamFilter<Object, Object*>(chainOutput, opDescriptionJSON, true);
        return static_cast<OneInputStreamOperator*>(filterOp);
    } else if (operatorType == Type_o::SQL) {
        // operatorType == "sql"
        // SQL StreamFilter currently only corresponds to Flink's StreamExecDropUpdateBefore
        // (StreamFilter<RowData> + DropUpdateBeforeFunction). Route it to the native
        // DropUpdateBeforeOperator only when the shadowed planner node injected the
        // "operator":"DropUpdateBefore" marker; otherwise fail fast instead of mis-routing.
        std::string operatorMarker = opDescriptionJSON.value("operator", "");
        if (operatorMarker == "DropUpdateBefore") {
            auto* dropUpdateBeforeOp = new DropUpdateBeforeOperator(opDescriptionJSON, chainOutput);
            dropUpdateBeforeOp->setup(std::move(task));
            // DropUpdateBefore is stateless: the Omni native format is already Flink-compatible.
            dropUpdateBeforeOp->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
            LOG("Operator DropUpdateBeforeOperator address " +
                std::to_string(reinterpret_cast<long>(dropUpdateBeforeOp)));
            return static_cast<OneInputStreamOperator*>(dropUpdateBeforeOp);
        }
        NOT_IMPL_EXCEPTION;
    } else {
        THROW_LOGIC_EXCEPTION("createOperator: invalid operatorType");
    }
}

StreamOperator* StreamOperatorFactory::CreateFlatMapOp(
    omnistream::OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto operatorType = opConfig.getOperatorType(); // 0(NULL), 1(SQL), 2(STREAM)
    if (operatorType == Type_o::STREAM) {
        auto* op = new datastream::StreamFlatMap<Object, Object*>(chainOutput, opDescriptionJSON, true);
        return static_cast<OneInputStreamOperator*>(op);
    } else if (operatorType == Type_o::SQL) {
        // operatorType == "sql"
        NOT_IMPL_EXCEPTION;
    } else {
        THROW_LOGIC_EXCEPTION("createOperator: invalid operatorType");
    }
}

StreamOperator* StreamOperatorFactory::CreateKeyedCoProcessOp(
    omnistream::OperatorPOD& opConfig,
    WatermarkGaugeExposingOutput* chainOutput,
    std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto operatorType = opConfig.getOperatorType(); // 0(NULL), 1(SQL), 2(STREAM)
    if (operatorType == Type_o::STREAM) {
        auto op = new datastream::KeyedCoProcessOperator<Object, Object*, Object*, Object*>(
            chainOutput, opDescriptionJSON, true);
        op->setup(std::move(task));
        auto twoInputOperator = static_cast<TwoInputStreamOperator*>(op);
        twoInputOperator->SetOperatorID(opConfig.getOperatorId());
        return twoInputOperator;
    } else if (operatorType == Type_o::SQL) {
        // operatorType == "sql"
        NOT_IMPL_EXCEPTION;
    } else {
        THROW_LOGIC_EXCEPTION("createOperator: invalid operatorType");
    }
}

StreamOperator* StreamOperatorFactory::CreateStreamingFileWriterOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);

    auto* bucketsBuilder = new BulkFormatBuilder<omnistream::VectorBatch*, std::string>(opDescriptionJSON);
    int bucketCheckInterval = 1000;

    auto* op = new StreamingFileWriter<omnistream::VectorBatch*>(bucketCheckInterval, bucketsBuilder);
    op->setOutput(chainOutput);
    // 文件 sink 的 bucket 检查定时器必须挂在 task 的 processing time service 上：
    // 回调经 mailbox 投递，在算子主线程执行，不会与 processBatch/endInput 并发访问 Buckets。
    op->setProcessingTimeService(task->createProcessingTimeService());
    op->setup();
    // SP-INTEROP: StreamingFileWriter 无 managed keyed state，Omni 原生格式即为 Flink 兼容。
    op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);

    LOG("Operator StreamingFileWriter address " + std::to_string(reinterpret_cast<long>(op)));
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreatePartitionCommitterOp(
    OperatorPOD& opConfig, WatermarkGaugeExposingOutput* chainOutput, std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto* op = new PartitionCommitter();
    // SP-INTEROP: PartitionCommitter 无 managed state，Omni 原生格式即为 Flink 兼容。
    op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);

    LOG("Operator PartitionCommitter address " + std::to_string(reinterpret_cast<long>(op)));
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateReduceOp(
    omnistream::OperatorPOD& opConfig,
    WatermarkGaugeExposingOutput* chainOutput,
    std::shared_ptr<omnistream::OmniStreamTask> task)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    auto operatorType = opConfig.getOperatorType(); // 0(NULL), 1(SQL), 2(STREAM)
    if (operatorType == Type_o::STREAM) {
        // 从 opConfig.getInputs()[0] 推导 Tuple/Pojo serializer，作为 reduce 的 ValueState
        // serializer。否则会落到 ObjectSerializer，CP 写入触发 NOT_IMPL_EXCEPTION。
        // 任何解析失败都不应阻塞 operator 构造，回退到 nullptr → operator 内退化为旧路径。
        TypeSerializer* valueSerializer = nullptr;
        try {
            const auto& inputs = opConfig.getInputs();
            if (!inputs.empty()) {
                const auto& inputType = inputs[0];
                TypeInformation* typeInfo = nullptr;
                if (inputType.kind == "basic") {
                    typeInfo = TypeInfoFactory::createTypeInfo(inputType.type.c_str());
                } else if (inputType.kind == "Tuple") {
                    auto fieldType = nlohmann::json::parse(inputType.type);
                    typeInfo = TypeInfoFactory::createTupleTypeInfo(fieldType);
                } else {
                    INFO_RELEASE(
                        "Error:CreateReduceOp: unsupported input kind '" << inputType.kind
                                                                         << "', falling back to ObjectSerializer");
                }
                if (typeInfo != nullptr) {
                    valueSerializer = typeInfo->getTypeSerializer();
                    delete typeInfo;
                    INFO_RELEASE(
                        "CreateReduceOp: built valueSerializer="
                        << (valueSerializer ? valueSerializer->getName() : "null"));
                }
            }
        } catch (const std::exception& e) {
            INFO_RELEASE(
                "Error:CreateReduceOp: exception while building valueSerializer: "
                << e.what() << ", falling back to ObjectSerializer");
            valueSerializer = nullptr;
        } catch (...) {
            INFO_RELEASE("Error:CreateReduceOp: unknown exception while building valueSerializer, falling back");
            valueSerializer = nullptr;
        }
        auto* op =
            new datastream::StreamGroupedReduceOperator<Object>(chainOutput, opDescriptionJSON, true, valueSerializer);
        op->setup(std::move(task));
        // 关键：必须把 operator ID 设到 op 上，否则 CP 时 op->GetOperatorID() 返回默认 OperatorID，
        // JM 把 state 存在那个错误 key 下，restore 用真实 operator ID 查就找不到 → 状态全丢。
        // StreamGroupedReduceOperator 同时继承 AbstractUdfStreamOperator 与 OneInputStreamOperator，
        // 两条路径都看得到 StreamOperator::SetOperatorID（diamond），直接调会 ambiguous，先 cast 一下。
        auto* oneInputOp = static_cast<OneInputStreamOperator*>(op);
        oneInputOp->SetOperatorID(opConfig.getOperatorId());
        return oneInputOp;
    } else if (operatorType == Type_o::SQL) {
        // operatorType == "sql"
        NOT_IMPL_EXCEPTION;
    } else {
        THROW_LOGIC_EXCEPTION("createOperator: invalid operatorType");
    }
}

StreamOperator* StreamOperatorFactory::CreateSinkWriterOp(
    omnistream::OperatorPOD& opConfig,
    WatermarkGaugeExposingOutput* chainOutput,
    std::shared_ptr<omnistream::OmniStreamTask> task,
    ProcessingTimeService* processingTimeService)
{
    DeliveryGuarantee deliveryGuarantee;
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    std::string deliveryGuaranteeStr = opDescriptionJSON["deliveryGuarantee"];
    LOG("deliveryGuaranteeStr:" + deliveryGuaranteeStr);
    if (deliveryGuaranteeStr == "EXACTLY_ONCE") {
        deliveryGuarantee = DeliveryGuarantee::EXACTLY_ONCE;
    } else if (deliveryGuaranteeStr == "AT_LEAST_ONCE") {
        deliveryGuarantee = DeliveryGuarantee::AT_LEAST_ONCE;
    } else {
        deliveryGuarantee = DeliveryGuarantee::NONE;
    }
    auto kafkaProducerConfig = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL);
    nlohmann::json kafkaProducerConfigJson = opDescriptionJSON["kafkaProducerConfig"];
    int64_t maxPushRecords = 100000;
    for (const auto& element : kafkaProducerConfigJson.items()) {
        std::string key = element.key();
        std::string value = element.value();
        std::string errorString;

        // check kv
        const std::map<std::string, std::string>::iterator& iter = ProducerConfig.find(key);
        if (iter != ProducerConfig.end() && iter->second != "") {
            kafkaProducerConfig->set(iter->second, value, errorString);
        }

        // opt kafka producer para from file
        std::unordered_map<std::string, std::string> optConsumerConfig = ConfigLoader::GetKafkaProducerConfig();
        for (const auto& pair : optConsumerConfig) {
            if (pair.first == "max.push.records") {
                maxPushRecords = std::stol(pair.second);
            } else {
                kafkaProducerConfig->set(pair.first, pair.second, errorString);
            }
        }

        LOG("kafkaProducerConfig set key:" << key << " value:" << value);
    }
    std::string transactionalIdPrefix = opDescriptionJSON.value("upsertMode", false)
                                            ? std::string{}
                                            : opDescriptionJSON["transactionalIdPrefix"].get<std::string>();
    LOG("transactionalIdPrefix:" + transactionalIdPrefix);
    std::string topic = opDescriptionJSON["topic"];
    LOG("topic:" + topic);
    auto kafkaSink = new KafkaSink(
        deliveryGuarantee, kafkaProducerConfig, transactionalIdPrefix, topic, opDescriptionJSON, maxPushRecords);

    auto* op = new SinkWriterOperator(kafkaSink, opDescriptionJSON);
    op->setProcessingTimeService(processingTimeService);
    if (opDescriptionJSON.value("upsertMode", false)) {
        op->setFlinkSavepointUnsupported("Upsert Kafka sink savepoints are unsupported");
        return static_cast<OneInputStreamOperator*>(op);
    }
    // SP-INTEROP: SinkWriter 使用 operator state（transactional IDs），无需 keyed state 格式转换，Omni 原生格式即为
    // Flink 兼容。
    op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);
    // todo 确认模板参数问题
    return static_cast<OneInputStreamOperator*>(op);
}

StreamOperator* StreamOperatorFactory::CreateCommitOp(
    omnistream::OperatorPOD& opConfig,
    WatermarkGaugeExposingOutput* chainOutput,
    std::shared_ptr<omnistream::OmniStreamTask> task,
    ProcessingTimeService* processingTimeService)
{
    auto description = opConfig.getDescription();
    nlohmann::json opDescriptionJSON = nlohmann::json::parse(description);
    bool isBatch = opDescriptionJSON["batch"];
    std::string hashPath = opDescriptionJSON["hash_path"];

    auto* op = new CommitterOperator(processingTimeService, isBatch, true);
    op->setup(std::move(task));
    if (opDescriptionJSON.contains("kafkaProducerConfig")) {
        std::unique_ptr<RdKafka::Conf> producerConfig(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
        for (const auto& element : opDescriptionJSON["kafkaProducerConfig"].items()) {
            const auto iter = ProducerConfig.find(element.key());
            if (iter != ProducerConfig.end() && !iter->second.empty()) {
                std::string errorString;
                if (producerConfig->set(iter->second, element.value().get<std::string>(), errorString) !=
                    RdKafka::Conf::CONF_OK) {
                    throw std::runtime_error("Kafka committer config " + element.key() + ": " + errorString);
                }
            }
        }
        for (const auto& pair : ConfigLoader::GetKafkaProducerConfig()) {
            if (pair.first != "max.push.records") {
                std::string errorString;
                if (producerConfig->set(pair.first, pair.second, errorString) != RdKafka::Conf::CONF_OK) {
                    throw std::runtime_error("Kafka committer override " + pair.first + ": " + errorString);
                }
            }
        }
        op->initFromKafkaConfig(std::move(producerConfig));
    }
    // SP-INTEROP: Committer 使用 operator state（committable list），无需 keyed state 格式转换，Omni 原生格式即为Flink
    // 兼容。
    op->setFlinkSavepointAdaptor(FlinkSavepointAdaptorType::OmniIsCompatible);

    return static_cast<OneInputStreamOperator*>(op);
}
} // namespace omnistream
