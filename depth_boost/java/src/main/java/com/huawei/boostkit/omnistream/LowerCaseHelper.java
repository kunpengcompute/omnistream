package com.huawei.boostkit.omnistream;

import sun.misc.Unsafe;

import java.lang.reflect.Field;
import java.util.Locale;

public class LowerCaseHelper {
    private static final Unsafe UNSAFE;
    private static final long VALUE_OFFSET;
    private static final long CODER_OFFSET;

    static {
        try {
            Field f = Unsafe.class.getDeclaredField("theUnsafe");
            f.setAccessible(true);
            UNSAFE = (Unsafe) f.get(null);

            VALUE_OFFSET = UNSAFE.objectFieldOffset(
                    String.class.getDeclaredField("value"));
            long coderOffset;
            try {
                coderOffset = UNSAFE.objectFieldOffset(String.class.getDeclaredField("coder"));
            } catch (NoSuchFieldException e) {
                // JDK 8 stores String.value as char[] and has no coder field.
                coderOffset = -1L;
            }
            CODER_OFFSET = coderOffset;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static String toLowerCaseFast(String input) throws InstantiationException {

        if (input == null || input.isEmpty()) {
            return input;
        }

        if (input.length() <= 1024 || CODER_OFFSET < 0) {
            return input.toLowerCase();
        }

        byte[] value = (byte[]) UNSAFE.getObject(input, VALUE_OFFSET);
        byte coder = UNSAFE.getByte(input, CODER_OFFSET);
        Locale locale = Locale.getDefault();
        String language = locale.getLanguage();
        if ("tr".equals(language) || "az".equals(language) || "lt".equals(language)) {
            return input.toLowerCase(locale);
        }

        // 单次 JNI：SVE 扫描（含 >0xFF 检查），无大写直接零拷贝返回原串。
        // status[0]: 0=无大写; 1=返回值为小写后的 value 数组; 2=含 JDK 专属字符，回退 JDK。
        int[] status = new int[1];
        byte[] lowered = nativeToLower(value, coder, status);
        if (lowered == null) {
            return (status[0] == 2) ? input.toLowerCase(locale) : input;
        }

        String res = (String) UNSAFE.allocateInstance(String.class);
        UNSAFE.putObject(res, VALUE_OFFSET, lowered);
        UNSAFE.putByte(res, CODER_OFFSET, coder);

        return res;
    }
    /**
     * @return null 表示无需 native 结果（status[0]==0 无大写 / status[0]==2 回退 JDK）；
     *         非 null 时 status[0]==1，返回小写后的 value 数组。
     */
    private static native byte[] nativeToLower(byte[] value, byte coder, int[] status);
}
