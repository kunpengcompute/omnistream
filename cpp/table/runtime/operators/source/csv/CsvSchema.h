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
#ifndef CSVSCHEMA_H
#define CSVSCHEMA_H

#pragma once
#include <string>
#include <vector>

#include "type/data_type.h"

namespace omnistream {
namespace csv {

class CsvSchema {
public:
    explicit CsvSchema(const std::vector<omniruntime::type::DataTypeId>& types) : types_(types)
    {
        arity_ = static_cast<int>(types_.size());
        columnSeparator_ = ',';
        quoteChar_ = '"';
        escapeChar_ = '\\';
        allowComments_ = false;
        arrayElementSeparator_ = ",";
        hasNullValue_ = false;
        nullValue_ = "";
        scales_.resize(arity_, 0);
        precisions_.resize(arity_, 0);
    }

    // Setter methods
    void setColumnSeparator(char separator)
    {
        columnSeparator_ = separator;
    }

    void setQuoteChar(char quote)
    {
        quoteChar_ = quote;
    }

    void setAllowComments(bool allow)
    {
        allowComments_ = allow;
    }

    void setArrayElementSeparator(const std::string& separator)
    {
        arrayElementSeparator_ = separator;
    }

    void setEscapeChar(char escape)
    {
        escapeChar_ = escape;
    }

    void setNullValue(const std::string& nullValue)
    {
        hasNullValue_ = true;
        nullValue_ = nullValue;
    }

    // Getter methods
    char getColumnSeparator() const
    {
        return columnSeparator_;
    }

    char getQuoteChar() const
    {
        return quoteChar_;
    }

    char getEscapeChar() const
    {
        return escapeChar_;
    }

    bool getAllowComments() const
    {
        return allowComments_;
    }

    std::string getArrayElementSeparator() const
    {
        return arrayElementSeparator_;
    }

    std::string getNullValue() const
    {
        return nullValue_;
    }

    void setIgnoreParseErrors(bool ignore) { ignoreParseErrors_ = ignore; }
    bool ignoresParseErrors() const { return ignoreParseErrors_; }

    bool hasNullValue() const
    {
        return hasNullValue_;
    }

    int getArity() const
    {
        return arity_;
    }

    std::vector<omniruntime::type::DataTypeId> getTypes() const
    {
        return types_;
    }

    omniruntime::type::DataTypeId getTypeAtIdx(int idx) const
    {
        return types_[idx];
    }

    void setScales(const std::vector<int32_t>& scales)
    {
        scales_ = scales;
    }

    std::vector<int32_t> getScales() const
    {
        return scales_;
    }

    int32_t getScaleAtIdx(int idx) const
    {
        if (idx < 0 || static_cast<size_t>(idx) >= scales_.size()) {
            return 0;
        }
        return scales_[idx];
    }

    void setPrecisions(const std::vector<int32_t>& precisions)
    {
        precisions_ = precisions;
    }

    std::vector<int32_t> getPrecisions() const
    {
        return precisions_;
    }

    int32_t getPrecisionAtIdx(int idx) const
    {
        if (idx < 0 || static_cast<size_t>(idx) >= precisions_.size()) {
            return 0;
        }
        return precisions_[idx];
    }

private:
    char columnSeparator_;
    char quoteChar_;
    char escapeChar_;
    bool allowComments_;
    std::string arrayElementSeparator_;
    bool hasNullValue_;
    bool ignoreParseErrors_ = false;
    std::string nullValue_;

    int arity_;
    std::vector<omniruntime::type::DataTypeId> types_;
    std::vector<int32_t> scales_;
    std::vector<int32_t> precisions_;
};

} // namespace csv
} // namespace omnistream
#endif
