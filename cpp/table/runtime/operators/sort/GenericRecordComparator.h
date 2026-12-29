/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#pragma once

#include <stdexcept>
#include <vector>
#include <nlohmann/json.hpp>
#include "table/data/RowData.h"
#include "table/types/logical/LogicalType.h"

class GenericRecordComparator {
public:
    explicit GenericRecordComparator(const nlohmann::json& description)
        : fields_(description.at("sortFieldIndices").get<std::vector<int>>()),
          ascending_(description.at("sortAscendingOrders").get<std::vector<bool>>()),
          nullsLast_(description.at("sortNullsIsLast").get<std::vector<bool>>())
    {
        const auto types = description.at("inputTypes").get<std::vector<std::string>>();
        if (fields_.size() != ascending_.size() || fields_.size() != nullsLast_.size())
            throw std::invalid_argument("TemporalSort sort arrays must have equal lengths");
        for (int field : fields_) {
            if (field < 0 || field >= static_cast<int>(types.size()))
                throw std::invalid_argument("TemporalSort sort field out of range");
            auto type = LogicalType::flinkTypeToOmniTypeId(types[field]);
            using namespace omniruntime::type;
            if (type != OMNI_INT && type != OMNI_DATE32 && type != OMNI_LONG && type != OMNI_VARCHAR &&
                type != OMNI_TIMESTAMP_WITHOUT_TIME_ZONE && type != OMNI_TIMESTAMP_WITH_LOCAL_TIME_ZONE &&
                type != OMNI_TIMESTAMP)
                throw std::invalid_argument("Unsupported TemporalSort secondary type: " + types[field]);
            types_.push_back(type);
        }
    }
    bool empty() const
    {
        return fields_.empty();
    }
    bool operator()(RowData* left, RowData* right) const
    {
        using namespace omniruntime::type;
        for (size_t i = 0; i < fields_.size(); ++i) {
            const int field = fields_[i];
            const bool ln = left->isNullAt(field), rn = right->isNullAt(field);
            // Null placement is absolute, independent of ASC / DESC.
            if (ln != rn) return ln ? !nullsLast_[i] : nullsLast_[i];
            if (ln) continue;
            int cmp = 0;
            if (types_[i] == OMNI_VARCHAR) {
                cmp = left->getStringView(field).compare(right->getStringView(field));
            } else if (types_[i] == OMNI_INT || types_[i] == OMNI_DATE32) {
                auto l = *left->getInt(field), r = *right->getInt(field);
                cmp = (l > r) - (l < r);
            } else {
                auto l = *left->getLong(field), r = *right->getLong(field);
                cmp = (l > r) - (l < r);
            }
            if (cmp != 0) return ascending_[i] ? cmp < 0 : cmp > 0;
        }
        return false;
    }

private:
    std::vector<int> fields_, types_;
    std::vector<bool> ascending_, nullsLast_;
};
