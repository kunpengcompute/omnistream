/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
#ifndef FLINK_TNEL_KEYED_PROCESS_FUNCTION_H
#define FLINK_TNEL_KEYED_PROCESS_FUNCTION_H

#include "functions/AbstractRichFunction.h"
#include "streaming/api/operators/TimestampedCollector.h"
#include "streaming/api/TimeDomain.h"
#include "table/data/JoinedRowData.h"
#include "table/data/vectorbatch/VectorBatch.h"
#include "api/common/state/ValueState.h"
#include "streaming/api/TimerService.h"

template <typename K, typename IN, typename O>
class KeyedProcessFunction : public AbstractRichFunction {
public:
    class Context {
    public:
        virtual ~Context() = default;
        virtual long timestamp() const = 0;
        virtual omnistream::streaming::TimerService* timerService() = 0;
        virtual K getCurrentKey() const = 0;
        virtual void setCurrentKey(K key) = 0;
    };

    class OnTimerContext : public Context {
    public:
        virtual ~OnTimerContext() = default;
        virtual K getCurrentKey() const override = 0;
        // Java: OnTimerContext.timeDomain(). Default INVALID for
        // implementations that do not care.
        virtual TimeDomain timeDomain() const
        {
            return TimeDomain::INVALID;
        }
    };
    // virtual void open(OpenContext* openContext) = 0;

    virtual void processElement(IN input, Context* ctx, TimestampedCollector* out) = 0;
    virtual void processBatch(omnistream::VectorBatch* inputBatch, Context& ctx, TimestampedCollector& out) = 0;
    // Java: onTimer(long timestamp, OnTimerContext ctx, Collector<OUT> out).
    // Default no-op: timer-driven subclasses (bounded RANGE OVER, RowTime
    // OVER) override it; element-driven ones (GroupAgg, TopN, unbounded
    // OVER) never see a timer fire and stay untouched.
    virtual void onTimer(long timestamp, OnTimerContext* ctx, TimestampedCollector* out) {}
    virtual JoinedRowData* getResultRow() = 0;

    ~KeyedProcessFunction() = default;
    virtual ValueState<K>* getValueState() = 0;
};

#endif // FLINK_TNEL_KEYED_PROCESS_FUNCTION_H
