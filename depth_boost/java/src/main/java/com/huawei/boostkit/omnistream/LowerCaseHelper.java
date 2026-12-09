package com.huawei.boostkit.omnistream;

import sun.misc.Unsafe;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Locale;

public class LowerCaseHelper {
    private static final Unsafe UNSAFE;
    private static final long VALUE_OFFSET;
    private static final long CODER_OFFSET;
    /**
     * 走 JNI/SVE 路径的最小长度阈值，可用 -Dlowercase.jni.threshold 覆盖。
     * 微基准实测（aarch64 SVE，en_US 与 zh_CN 曲线一致）：mixed 形态交叉点 56~64，
     * JDK ≈ 6.1ns/字符（无固定开销），JNI ≈ 0.21ns/字符 + 约 300ns 调用开销，
     * 1024 字符处 JNI 快 10.6×。默认 64：>=64 的 mixed 字符串 JNI 已不慢于 JDK。
     * 0 或负值 = 强制 JNI，极大值 = 强制 JDK（用于对拍/压测）。
     */
    private static final int JNI_THRESHOLD =
            Integer.getInteger("lowercase.jni.threshold", 64);

    static {
        // 原生库由 DepthBoostNativeLoader 统一加载，这里不再 System.loadLibrary。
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

        if (input.length() <= JNI_THRESHOLD || CODER_OFFSET < 0) {
            return input.toLowerCase();
        }

        byte[] value = (byte[]) UNSAFE.getObject(input, VALUE_OFFSET);
        byte coder = UNSAFE.getByte(input, CODER_OFFSET);
        Locale locale = Locale.getDefault();
        String language = locale.getLanguage();
        if ("tr".equals(language) || "az".equals(language) || "lt".equals(language)) {
            return input.toLowerCase(locale);
        }

        // 第一次 JNI：只扫描。status[0]: 0=无大写; 1=有大写; 2=含 >0xFF 字符，回退 JDK。
        int[] status = new int[1];
        nativeScan(value, coder, status);
        int st = status[0];
        if (st == 2) {
            return input.toLowerCase(locale);
        }
        if (st == 0) {
            // 无大写：零拷贝返回原串（不新建 String，不复制数组）。
            return input;
        }

        // 有大写：复制回 Java 侧（Arrays.copyOf 是 JIT intrinsic），native 只做原地转换。
        byte[] copy = Arrays.copyOf(value, value.length);
        nativeLower(copy, coder);
        String res = (String) UNSAFE.allocateInstance(String.class);
        UNSAFE.putObject(res, VALUE_OFFSET, copy);
        UNSAFE.putByte(res, CODER_OFFSET, coder);

        return res;
    }
    private static native void nativeScan(byte[] value, byte coder, int[] status);
    private static native void nativeLower(byte[] value, byte coder);
}
