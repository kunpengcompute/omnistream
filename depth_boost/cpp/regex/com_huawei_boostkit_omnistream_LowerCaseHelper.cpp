#include "com_huawei_boostkit_omnistream_LowerCaseHelper.h"
#include <jni.h>
#include <string>
#include <vector>
#include <cctype>
#include <iostream>
#include <cstdint>
#include <cstring>
#include <array>
#include <arm_sve.h>
#include "lower_case_mappings.h"


static uint32_t CON[65536];

__attribute__((target("arch=armv8-a"))) static void initTable()
{
    for (uint32_t i = 0; i < 65536; ++i) {
        CON[i] = i;
    }
    for (const CaseMapping& m : CASE_MAPPINGS) {
        CON[m.from] = m.to;
    }
}

__attribute__((target("arch=armv8-a"))) jint JNI_OnLoad(JavaVM *vm, void *reserved)
{
    initTable();
    return JNI_VERSION_1_8;
}

void handle_group(uint16_t *data, int page_index, svbool_t pg, svuint16_t v) {
    svbool_t start_192 = svcmpge_n_u16(pg, v, (uint16_t) 192);
    svbool_t end_4301 = svcmple_n_u16(pg, v, (uint16_t) 4301);
    svbool_t lookup_mask = svand_b_z(pg, start_192, end_4301);


    svbool_t start_7680 = svcmpge_n_u16(pg, v, (uint16_t) 7680);
    svbool_t end_11506 = svcmple_n_u16(pg, v, (uint16_t) 11506);
    lookup_mask = svorr_b_z(pg, lookup_mask, svand_b_z(pg, start_7680, end_11506));


    svbool_t start_42560 = svcmpge_n_u16(pg, v, (uint16_t) 42560);
    svbool_t end_42922 = svcmple_n_u16(pg, v, (uint16_t) 42922);
    lookup_mask = svorr_b_z(pg, lookup_mask, svand_b_z(pg, start_42560, end_42922));


    svbool_t start_65313 = svcmpge_n_u16(pg, v, (uint16_t) 65313);
    svbool_t end_65338 = svcmple_n_u16(pg, v, (uint16_t) 65338);
    lookup_mask = svorr_b_z(pg, lookup_mask, svand_b_z(pg, start_65313, end_65338));


    int count = svcntp_b16(pg, lookup_mask);
    if (count > 0) {
        uint16_t a_mask_65338[svcntp_b16(pg, pg)];
        svst1_u16(pg, a_mask_65338, svdup_u16_z(lookup_mask, 1));
        for (int k = 0; k < svcntp_b16(pg, pg); k++) {
            if (a_mask_65338[k] == 1) {
                data[page_index + k] = CON[data[page_index + k]];
            }
        }
    }
}

void lower_sve_u16(uint16_t *data, int len) {

    int i = 0;
    int vl = svcnth();
    while (i < len) {
        // predicate：有效元素
        svbool_t pg = svwhilelt_b16(i, len);

        // load
        svuint16_t v = svld1_u16(pg, &data[i]);

        // 'A' <= c
        svbool_t geA = svcmpge_n_u16(pg, v, 'A');

        // c <= 'Z'
        svbool_t leZ = svcmple_n_u16(pg, v, 'Z');

        // A..Z mask
        svbool_t mask = svand_b_z(pg, geA, leZ);

        // +32
        svuint16_t v_lower = svadd_n_u16_z(mask, v, 32);

        // blend
        v = svsel(mask, v_lower, v);

        // store
        svst1_u16(pg, &data[i], v);

        if (svcntp_b16(pg, mask) == (((len - i) <= vl) ? len - i : vl)) {
            i += vl;
            continue;
        }
        handle_group(data, i, pg, v);
        i += vl;
    }
}


void lower_sve_u8(uint8_t *data, int len) {
    int i = 0;
    int vl = svcntb();
    while (i < len) {
        // predicate：有效元素
        svbool_t pg = svwhilelt_b8(i, len);

        // load
        svuint8_t v = svld1_u8(pg, &data[i]);

        svbool_t geA = svcmpge_n_u8(pg, v, 'A');
        svbool_t leZ = svcmple_n_u8(pg, v, 'Z');
        svbool_t mask = svand_b_z(pg, geA, leZ);

        // Latin1 uppercase ranges exclude the multiplication sign (0xD7).
        svbool_t geC0 = svcmpge_n_u8(pg, v, 0xC0);
        svbool_t leD6 = svcmple_n_u8(pg, v, 0xD6);
        svbool_t lowerRange = svand_b_z(pg, geC0, leD6);
        svbool_t geD8 = svcmpge_n_u8(pg, v, 0xD8);
        svbool_t leDE = svcmple_n_u8(pg, v, 0xDE);
        svbool_t upperRange = svand_b_z(pg, geD8, leDE);
        mask = svorr_b_z(pg, mask, svorr_b_z(pg, lowerRange, upperRange));
        // +32
        svuint8_t v_lower = svadd_n_u8_z(mask, v, 32);
        // blend
        v = svsel(mask, v_lower, v);
        // store
        svst1_u8(pg, &data[i], v);
        i += vl;
    }
}

// 单次 JNI：SVE 扫描 + （必要时）复制小写。
// status[0]: 0=无大写（Java 零拷贝返回原串）; 1=返回值为小写后的数组; 2=含 JDK 专属字符（Java 回退 JDK）。
JNIEXPORT jbyteArray JNICALL Java_com_huawei_boostkit_omnistream_LowerCaseHelper_nativeToLower
        (JNIEnv *env, jclass cls, jbyteArray value, jbyte coder, jintArray status) {
    jsize nbytes = env->GetArrayLength(value);
    jboolean isCopy;
    jbyte *data = env->GetByteArrayElements(value, &isCopy);
    if (data == nullptr) {
        return nullptr;
    }

    int st;
    if (coder == 1) {
        const uint16_t *d = reinterpret_cast<const uint16_t *>(data);
        int len = static_cast<int>(nbytes / sizeof(uint16_t));
        bool hasUpper = false;
        bool hasHigh = false; // Any character outside Latin1 requires the JDK mapping.
        int vl = svcnth();
        for (int i = 0; i < len; i += vl) {
            svbool_t pg = svwhilelt_b16(i, len);
            svuint16_t v = svld1_u16(pg, &d[i]);

            svbool_t upper = svand_b_z(pg, svcmpge_n_u16(pg, v, 'A'), svcmple_n_u16(pg, v, 'Z'));
            upper = svorr_b_z(pg, upper, svand_b_z(pg, svcmpge_n_u16(pg, v, 0xC0), svcmple_n_u16(pg, v, 0xD6)));
            upper = svorr_b_z(pg, upper, svand_b_z(pg, svcmpge_n_u16(pg, v, 0xD8), svcmple_n_u16(pg, v, 0xDE)));

            if (svcntp_b16(pg, upper) > 0) {
                hasUpper = true;
            }
            if (svcntp_b16(pg, svcmpgt_n_u16(pg, v, 0xFF)) > 0) {
                hasHigh = true;
            }
            if (hasHigh) {
                break; // 已可判定 status=2
            }
        }
        st = hasHigh ? 2 : (hasUpper ? 1 : 0);
    } else {
        const uint8_t *d = reinterpret_cast<const uint8_t *>(data);
        bool hasUpper = false;
        int vl = svcntb();
        for (int i = 0; i < nbytes; i += vl) {
            svbool_t pg = svwhilelt_b8(i, nbytes);
            svuint8_t v = svld1_u8(pg, &d[i]);

            svbool_t upper = svand_b_z(pg, svcmpge_n_u8(pg, v, 'A'), svcmple_n_u8(pg, v, 'Z'));
            upper = svorr_b_z(pg, upper, svand_b_z(pg, svcmpge_n_u8(pg, v, 0xC0), svcmple_n_u8(pg, v, 0xD6)));
            upper = svorr_b_z(pg, upper, svand_b_z(pg, svcmpge_n_u8(pg, v, 0xD8), svcmple_n_u8(pg, v, 0xDE)));
            if (svcntp_b8(pg, upper) > 0) {
                hasUpper = true;
                break;
            }
        }
        st = hasUpper ? 1 : 0;
    }

    jint stJ = st;
    env->SetIntArrayRegion(status, 0, 1, &stJ);

    if (st != 1) {
        env->ReleaseByteArrayElements(value, data, JNI_ABORT);
        return nullptr;
    }

    // 复制 + 原地小写（与旧 nativeLower 等价）
    jbyteArray lowered = env->NewByteArray(nbytes);
    if (lowered == nullptr) {
        env->ReleaseByteArrayElements(value, data, JNI_ABORT);
        return nullptr;
    }
    jbyte *o = static_cast<jbyte *>(env->GetPrimitiveArrayCritical(lowered, nullptr));
    if (o == nullptr) {
        env->DeleteLocalRef(lowered);
        env->ReleaseByteArrayElements(value, data, JNI_ABORT);
        return nullptr;
    }
    memcpy(o, data, static_cast<size_t>(nbytes));
    if (coder == 1) {
        lower_sve_u16(reinterpret_cast<uint16_t *>(o), static_cast<int>(nbytes / sizeof(uint16_t)));
    } else {
        lower_sve_u8(reinterpret_cast<uint8_t *>(o), nbytes);
    }
    env->ReleasePrimitiveArrayCritical(lowered, o, 0);
    env->ReleaseByteArrayElements(value, data, JNI_ABORT);
    return lowered;
}
