/* Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved. */
#pragma once

#include "LogicalType.h"

class DecimalType : public BasicLogicalType {
public:
    DecimalType(bool nullable, int precision, int scale)
        : BasicLogicalType(
              nullable,
              precision < 19 ? omniruntime::type::OMNI_DECIMAL64 : omniruntime::type::OMNI_DECIMAL128,
              "DECIMAL"),
          precision_(precision),
          scale_(scale)
    {
        if (precision < 1 || precision > 38 || scale < 0 || scale > precision)
            throw std::invalid_argument("Invalid DECIMAL precision or scale");
    }

    nlohmann::json toJson() const override
    {
        auto result = BasicLogicalType::toJson();
        result["precision"] = precision_;
        result["scale"] = scale_;
        return result;
    }

private:
    int precision_;
    int scale_;
};
