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
#ifndef FLINK_TNEL_KEYED_PROCESS_OPERATOR_H
#define FLINK_TNEL_KEYED_PROCESS_OPERATOR_H

#include "ChainingStrategy.h"
#include "streaming/api/operators/AbstractUdfStreamOperator.h"
#include "streaming/api/operators/OneInputStreamOperator.h"
#include "streaming/api/operators/Triggerable.h"
#include "streaming/api/SimpleTimerService.h"
#include "TimestampedCollector.h"
#include "streaming/runtime/streamrecord/StreamRecord.h"
#include "runtime/state/VoidNamespace.h"
#include "streaming/api/functions/KeyedProcessFunction.h"
#include "table/runtime/operators/aggregate/GroupAggFunction.h"
#include "runtime/operators/rank/AbstractTopNFunction.h"
#include "runtime/operators/rank/FastTop1Function.h"

// K => Key Type, IN => Input Type, OUT => Output Type

template <typename K, typename IN, typename OUT>
class ContextImpl;

template <typename K, typename IN, typename OUT>
class OnTimerContextImpl;

template <typename K, typename IN, typename OUT>
class KeyedProcessOperator : public AbstractUdfStreamOperator<KeyedProcessFunction<K, IN, OUT>, K>,
                             public OneInputStreamOperator,
                             public Triggerable<K, VoidNamespace> {
public:
    using F = KeyedProcessFunction<K, IN, OUT>;

    KeyedProcessOperator(F* function, Output* output, nlohmann::json desc) : AbstractUdfStreamOperator<F, K>(function)
    {
        this->chainingStrategy = ChainingStrategy::ALWAYS;
        this->output = output;
        if (desc.contains("partitionKey")) {
            this->keyedIndex = desc.at("partitionKey").get<std::vector<int>>();
        } else {
            this->keyedIndex = desc["grouping"].get<std::vector<int32_t>>();
        }
    }

    ~KeyedProcessOperator() override;

    // ---- timer wiring (mirrors KeyedCoProcessOperator::open) ----
    // Timer callbacks dispatched into the user function's onTimer; defined
    // after the context classes below.
    void onEventTime(TimerHeapInternalTimer<K, VoidNamespace>* timer) override;
    void onProcessingTime(TimerHeapInternalTimer<K, VoidNamespace>* timer) override;

    // Exposes the operator's timer service: tests fire proc-time timers
    // deterministically through ProcessingTimeCallback::OnProcessingTime and
    // advance event time through advanceWatermark (WindowJoinOperatorTest
    // style). Null when the timer wiring was unavailable at open() (legacy
    // harnesses without an InternalTimeServiceManager).
    InternalTimerServiceImpl<K, VoidNamespace>* getUserTimerService() const
    {
        return userTimerService;
    }

    void open() override
    {
        AbstractUdfStreamOperator<F, K>::open();
        collector = new TimestampedCollector(this->output);
        // The internal timer service exists whenever the operator went
        // through the keyed initializeState chain: StreamTaskStateInitializer
        // creates an InternalTimeServiceManager for every keyed state
        // backend. Guarded so a legacy harness without the manager keeps the
        // old timerService() == nullptr behaviour instead of throwing.
        if (this->timeServiceManager != nullptr) {
            auto* internalTimerService = this->template getInternalTimerService<VoidNamespace>(
                "user-timers", new VoidNamespaceSerializer(), this);
            userTimerService = internalTimerService;
            auto timerService = std::make_shared<SimpleTimerService>(internalTimerService);
            context = new ContextImpl<K, IN, OUT>(timerService, this);
            onTimerContext = new OnTimerContextImpl<K, IN, OUT>(timerService, this);
        } else {
            LOG("KeyedProcessOperator open(): no InternalTimeServiceManager, timerService() stays null");
            context = new ContextImpl<K, IN, OUT>(nullptr, this);
            onTimerContext = new OnTimerContextImpl<K, IN, OUT>(nullptr, this);
        }
        // userFunction has already been opened in AbstractUdfStreamFunction's open
        reUseKeyRow = BinaryRowData::createBinaryRowDataWithMem(keyedIndex.size());
    }

    void close() override
    {
    }

    JoinedRowData* getResultRow()
    {
        return this->userFunction->getResultRow();
    }
    void ProcessWatermark(Watermark* watermark) override
    {
        AbstractStreamOperator<K>::ProcessWatermark(watermark);
    }
    void processElement(StreamRecord* element) override
    {
        collector->setTimestamp(element);
        if (context->element != nullptr) {
            delete context->element;
        }
        context->element = element;
        // In sql API, all input StreamRecord for operator is RowData*
        this->userFunction->processElement(static_cast<IN>(element->getValue()), context, collector); // GroupAgg
        context->element = nullptr;
    }

    void processBatch(StreamRecord* element) override
    {
        auto elementGuard = std::unique_ptr<StreamRecord>(element);
        LOG("KeyedProcessOperator processBatch running");
        this->userFunction->processBatch(
            reinterpret_cast<omnistream::VectorBatch*>(element->getValue()),
            *context,
            *collector); // GroupAgg
        LOG("KeyedProcessOperator processBatch end");
    }

    void initializeState(StreamTaskStateInitializerImpl* initializer, TypeSerializer* keySerializer) override
    {
        INFO_RELEASE(
            "savepoint: KeyedProcessOperator initializeState with initializer, operatorID: "
            << OneInputStreamOperator::GetOperatorID().toString());
        AbstractStreamOperator<K>::SetOperatorID(OneInputStreamOperator::GetOperatorID().toString());
        AbstractStreamOperator<K>::initializeState(initializer, keySerializer);
        // Operator specifig initialization
    }

    void notifyCheckpointComplete(long checkpointId) override
    {
        AbstractUdfStreamOperator<F, K>::notifyCheckpointComplete(checkpointId);
    }

    void notifyCheckpointAborted(long checkpointId) override
    {
        AbstractUdfStreamOperator<F, K>::notifyCheckpointAborted(checkpointId);
    }

    bool isSetKeyContextElement() override
    {
        return true;
    }
    void setKeyContextElement(StreamRecord* record)
    {
        for (size_t i = 0; i < keyedIndex.size(); ++i) {
            int64_t keyVal = *(reinterpret_cast<RowData*>(record->getValue())->getLong(keyedIndex[i]));
            reUseKeyRow->setLong(i, keyVal);
        }
        // Check if K is RowData*
        if constexpr (std::is_same_v<K, RowData*>) {
            this->setCurrentKey(reUseKeyRow);
        }
    }

    const char* getName() override
    {
        return "KeyedProcessOperator";
    }

    std::string getTypeName() override
    {
        std::string typeName = "KeyedProcessOperator";
        typeName.append(__PRETTY_FUNCTION__);
        return typeName;
    }

    void processWatermarkStatus(WatermarkStatus* watermarkStatus) override
    {
        this->output->emitWatermarkStatus(watermarkStatus);
    }

private:
    // All raw-pointer members must be null-initialized: they are assigned in
    // open(), and the out-of-line destructor (which deletes them) must
    // tolerate operators that were constructed but never opened — e.g. the
    // KeyedProcessOperatorTest.Constructor path. delete on nullptr is a no-op.
    TimestampedCollector* collector = nullptr;
    ContextImpl<K, IN, OUT>* context = nullptr;
    OnTimerContextImpl<K, IN, OUT>* onTimerContext = nullptr;
    InternalTimerServiceImpl<K, VoidNamespace>* userTimerService = nullptr;
    std::vector<int32_t> keyedIndex;
    BinaryRowData* reUseKeyRow = nullptr;
};

template <typename K, typename IN, typename OUT>
class ContextImpl : public KeyedProcessFunction<K, IN, OUT>::Context {
public:
    ContextImpl(
        std::shared_ptr<omnistream::streaming::TimerService> timerService, KeyedProcessOperator<K, IN, OUT>* owner)
        : KeyedProcessFunction<K, IN, OUT>::Context(),
          localTimerService(timerService),
          owner_(owner)
    {
    }
    long timestamp() const override
    {
        if (element != nullptr && element->hasTimestamp()) {
            return element->getTimestamp();
        }
        return 0;
    }

    omnistream::streaming::TimerService* timerService() override
    {
        return localTimerService.get();
    }

    K getCurrentKey() const override
    {
        return owner_->getCurrentKey();
    }
    void setCurrentKey(K key) override
    {
        owner_->setCurrentKey(key);
    }
    StreamRecord* element = nullptr;

private:
    std::shared_ptr<omnistream::streaming::TimerService> localTimerService;
    KeyedProcessOperator<K, IN, OUT>* owner_;
};

template <typename K, typename IN, typename OUT>
class OnTimerContextImpl : public KeyedProcessFunction<K, IN, OUT>::OnTimerContext {
public:
    OnTimerContextImpl(
        std::shared_ptr<omnistream::streaming::TimerService> timerService, KeyedProcessOperator<K, IN, OUT>* owner)
        : localTimerService(timerService),
          owner_(owner)
    {
    }

    long timestamp() const override
    {
        return timer != nullptr ? timer->getTimestamp() : 0;
    }

    omnistream::streaming::TimerService* timerService() override
    {
        return localTimerService.get();
    }

    TimeDomain timeDomain() const override
    {
        return localTimeDomain;
    }

    K getCurrentKey() const override
    {
        // The timer service restores the timer's key as the operator's
        // current key right before dispatching, same as Java.
        return timer != nullptr ? timer->getKey() : owner_->getCurrentKey();
    }

    void setCurrentKey(K key) override
    {
        // The platform's Context declares setCurrentKey pure virtual. The
        // timer path never calls it (the timer service restores the key
        // itself before dispatch), but the interface must be honoured:
        // delegate to the operator, same as ContextImpl.
        owner_->setCurrentKey(key);
    }

    TimeDomain localTimeDomain = TimeDomain::INVALID;
    TimerHeapInternalTimer<K, VoidNamespace>* timer = nullptr;

private:
    std::shared_ptr<omnistream::streaming::TimerService> localTimerService;
    KeyedProcessOperator<K, IN, OUT>* owner_;
};

// ---- out-of-line definitions (need the context classes to be complete) ----

template <typename K, typename IN, typename OUT>
KeyedProcessOperator<K, IN, OUT>::~KeyedProcessOperator()
{
    delete collector;
    delete context;
    delete onTimerContext;
}

template <typename K, typename IN, typename OUT>
void KeyedProcessOperator<K, IN, OUT>::onEventTime(TimerHeapInternalTimer<K, VoidNamespace>* timer)
{
    // Event-time firing: the output row carries the timer's timestamp
    // (Java: TimestampedCollector.setAbsoluteTimestamp).
    collector->setAbsoluteTimestamp(timer->getTimestamp());
    onTimerContext->localTimeDomain = TimeDomain::EVENT_TIME;
    onTimerContext->timer = timer;
    this->userFunction->onTimer(timer->getTimestamp(), onTimerContext, collector);
    onTimerContext->localTimeDomain = TimeDomain::INVALID;
    onTimerContext->timer = nullptr;
}

template <typename K, typename IN, typename OUT>
void KeyedProcessOperator<K, IN, OUT>::onProcessingTime(TimerHeapInternalTimer<K, VoidNamespace>* timer)
{
    // Processing-time firing: Java's ProcTimeRangeBoundedPrecedingFunction
    // explicitly erases the timestamp the timer set on the collector, so
    // proc-time output rows are emitted untimestamped (same as
    // KeyedCoProcessOperator::onProcessingTime).
    collector->eraseTimestamp();
    onTimerContext->localTimeDomain = TimeDomain::PROCESSING_TIME;
    onTimerContext->timer = timer;
    this->userFunction->onTimer(timer->getTimestamp(), onTimerContext, collector);
    onTimerContext->localTimeDomain = TimeDomain::INVALID;
    onTimerContext->timer = nullptr;
}

#endif // FLINK_TNEL_KEYED_PROCESS_OPERATOR_H
