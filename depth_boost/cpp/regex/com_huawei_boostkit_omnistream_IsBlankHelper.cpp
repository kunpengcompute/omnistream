#include "com_huawei_boostkit_omnistream_IsBlankHelper.h"
#include <arm_sve.h>
#include <cstddef>
#include <cstdint>

extern "C" {

// Unicode whitespace range table (BMP), matches Java Character.isWhitespace(int):
//   ASCII: 0x09-0x0D (\t \n \v \f \r), 0x1C-0x1F (file/group/record/unit sep), 0x20 (space)
//   Unicode: 0x1680 (OGHAM), 0x2000-0x2006 (EN QUAD..SIX-PER-EM SPACE),
//            0x2008-0x200A (PUNCTUATION..HAIR SPACE),
//            0x2028 (LINE SEP), 0x2029 (PARA SEP),
//            0x205F (MED MATH SPACE), 0x3000 (IDEOGRAPHIC SPACE)
// Note: 0x00A0 (NBSP), 0x2007 (FIGURE SPACE), and 0x202F (NARROW NBSP) are NOT
// isWhitespace per Java 17. We exclude them.
static const struct { uint16_t lo, hi; } UNICODE_WS[] = {
    {0x0009, 0x000D},
    {0x001C, 0x001F},
    {0x0020, 0x0020},
    {0x1680, 0x1680},
    {0x2000, 0x2006},
    {0x2008, 0x200A},
    {0x2028, 0x2029},
    {0x205F, 0x205F},
    {0x3000, 0x3000},
};
static const int N_WS = sizeof(UNICODE_WS) / sizeof(UNICODE_WS[0]);

static inline bool is_uni_ws(uint16_t c) {
    // Ranges are sorted ascending; linear scan with early-exit.
    // Stop at the first matching range or the next range above the character.
    for (int k = 0; k < N_WS; k++) {
        if (c < UNICODE_WS[k].lo) return false;
        if (c <= UNICODE_WS[k].hi) return true;
    }
    return false;
}

// UTF-16 isBlank check (JDK 9+ coder=1) or JDK 8 char[] path
static jboolean isBlank_utf16(const uint8_t* bytes, size_t nbytes) {
    size_t nchars = nbytes / 2;
    const uint16_t* chars = reinterpret_cast<const uint16_t*>(bytes);
    size_t i = 0;
    int vl = svcnth();
    while (i + vl <= nchars) {
        svbool_t pg = svptrue_b16();
        svuint16_t v = svld1_u16(pg, &chars[i]);

        // ASCII whitespace ranges: 0x09-0x0D, 0x1C-0x1F, 0x20
        svbool_t ge09 = svcmpge_n_u16(pg, v, 0x09);
        svbool_t le0D = svcmple_n_u16(pg, v, 0x0D);
        svbool_t r1 = svand_b_z(pg, ge09, le0D);
        svbool_t ge1C = svcmpge_n_u16(pg, v, 0x1C);
        svbool_t le1F = svcmple_n_u16(pg, v, 0x1F);
        svbool_t r2 = svand_b_z(pg, ge1C, le1F);
        svbool_t eq20 = svcmpeq_n_u16(pg, v, 0x20);
        svbool_t ascii_ws = svorr_b_z(pg, svorr_b_z(pg, r1, r2), eq20);

        // Any char < 128 that is NOT in ascii_ws is a definitive non-ws char.
        svbool_t lt128 = svcmplt_n_u16(pg, v, 128);
        svbool_t non_ws_ascii = svbic_b_z(pg, lt128, ascii_ws);
        if (svcntp_b16(pg, non_ws_ascii) > 0) return JNI_FALSE;

        // For chars >= 128, scalar check via Unicode whitespace range table
        uint16_t lanes[svcnth()];
        svst1_u16(pg, lanes, v);
        for (int j = 0; j < vl; j++) {
            if (lanes[j] >= 128 && !is_uni_ws(lanes[j])) return JNI_FALSE;
        }
        i += vl;
    }
    // Scalar tail
    while (i < nchars) {
        if (!is_uni_ws(chars[i])) return JNI_FALSE;
        i++;
    }
    return JNI_TRUE;
}

// Latin1 isBlank check (JDK 9+ coder=0). Only ASCII whitespace exists in Latin1 (0-255),
// no Unicode chars to worry about.
static jboolean isBlank_latin1(const uint8_t* bytes, size_t nbytes) {
    size_t i = 0;
    int vl = svcntb();
    while (i + vl <= nbytes) {
        svbool_t pg = svptrue_b8();
        svuint8_t v = svld1_u8(pg, &bytes[i]);

        // ASCII whitespace: 0x09-0x0D, 0x1C-0x1F, 0x20
        svbool_t ge09 = svcmpge_n_u8(pg, v, 0x09);
        svbool_t le0D = svcmple_n_u8(pg, v, 0x0D);
        svbool_t r1 = svand_b_z(pg, ge09, le0D);
        svbool_t ge1C = svcmpge_n_u8(pg, v, 0x1C);
        svbool_t le1F = svcmple_n_u8(pg, v, 0x1F);
        svbool_t r2 = svand_b_z(pg, ge1C, le1F);
        svbool_t eq20 = svcmpeq_n_u8(pg, v, 0x20);
        svbool_t is_ws = svorr_b_z(pg, svorr_b_z(pg, r1, r2), eq20);

        int ws_count = svcntp_b8(pg, is_ws);
        if (ws_count < vl && (size_t)(i + vl) <= nbytes) {
            return JNI_FALSE;
        }
        i += vl;
    }
    while (i < nbytes) {
        uint8_t c = bytes[i];
        bool ws = (c >= 0x09 && c <= 0x0D) || (c >= 0x1C && c <= 0x1F) || c == 0x20;
        if (!ws) return JNI_FALSE;
        i++;
    }
    return JNI_TRUE;
}

JNIEXPORT jboolean JNICALL
Java_com_huawei_boostkit_omnistream_IsBlankHelper_nativeIsBlank(JNIEnv* env, jclass cls, jbyteArray value, jbyte coder) {
    if (!value) return JNI_TRUE;
    jsize nbytes = env->GetArrayLength(value);
    if (nbytes == 0) return JNI_TRUE;
    jbyte* data = static_cast<jbyte*>(env->GetPrimitiveArrayCritical(value, NULL));
    if (!data) return JNI_TRUE;
    jboolean result;
    if (coder == 1) {
        result = isBlank_utf16(reinterpret_cast<const uint8_t*>(data), nbytes);
    } else {
        result = isBlank_latin1(reinterpret_cast<const uint8_t*>(data), nbytes);
    }
    env->ReleasePrimitiveArrayCritical(value, data, JNI_ABORT);
    return result;
}

JNIEXPORT jboolean JNICALL
Java_com_huawei_boostkit_omnistream_IsBlankHelper_nativeIsBlankChars(JNIEnv* env, jclass cls, jcharArray value) {
    if (!value) return JNI_TRUE;
    jsize nchars = env->GetArrayLength(value);
    if (nchars == 0) return JNI_TRUE;
    jchar* data = static_cast<jchar*>(env->GetPrimitiveArrayCritical(value, NULL));
    if (!data) return JNI_TRUE;
    jboolean result = isBlank_utf16(
            reinterpret_cast<const uint8_t*>(data),
            static_cast<size_t>(nchars) * sizeof(jchar));
    env->ReleasePrimitiveArrayCritical(value, data, JNI_ABORT);
    return result;
}

}
