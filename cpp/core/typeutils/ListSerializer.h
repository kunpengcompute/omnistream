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

#ifndef OMNISTREAM_LISTSERIALIZER_H
#define OMNISTREAM_LISTSERIALIZER_H
#include "TypeSerializerSingleton.h"
#include "SerializerJsonInfo.h"

class ListSerializer : public TypeSerializerSingleton {
public:
    explicit ListSerializer(TypeSerializer* elementSerializer);

    ~ListSerializer() override
    {
        if (elementSerializer != nullptr) {
            delete elementSerializer;
            elementSerializer = nullptr;
        }
    }

    void* deserialize(DataInputView& source) override;
    void serialize(void* record, DataOutputSerializer& target) override;
    void deserialize(Object* buffer, DataInputView& source) override;
    void serialize(Object* buffer, DataOutputSerializer& target) override;
    BackendDataType getBackendId() const override;

    TypeSerializer* getElementSerializer() const
    {
        return elementSerializer;
    }

    void setSubBufferReusable(bool bufferReusable_) override;

    Object* GetBuffer() override;

    std::string toJson() override
    {
        SerializerJsonInfo typeJson = {SerializerType::LIST, "", nullptr, elementSerializer};
        return typeJson.toJson();
    }

private:
    TypeSerializer* elementSerializer = nullptr;
};

#endif // OMNISTREAM_LISTSERIALIZER_H
