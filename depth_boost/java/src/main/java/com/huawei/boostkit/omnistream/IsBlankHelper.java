package com.huawei.boostkit.omnistream;

import sun.misc.Unsafe;

import java.lang.reflect.Field;

/**
 * JNI bridge for {@code org.apache.commons.lang3.StringUtils.isBlank(CharSequence)}.
 */
public class IsBlankHelper {
    private static final Unsafe UNSAFE;
    private static final long VALUE_OFFSET;
    private static final long CODER_OFFSET;

    static {
        Unsafe unsafe = null;
        long valueOffset = -1L;
        long coderOffset = -1L;
        try {
            Field field = Unsafe.class.getDeclaredField("theUnsafe");
            field.setAccessible(true);
            Unsafe candidate = (Unsafe) field.get(null);
            valueOffset = candidate.objectFieldOffset(String.class.getDeclaredField("value"));
            try {
                coderOffset = candidate.objectFieldOffset(String.class.getDeclaredField("coder"));
            } catch (NoSuchFieldException e) {
                // JDK 8 uses char[] instead of compact byte[] strings.
            }
            unsafe = candidate;
        } catch (ReflectiveOperationException | RuntimeException e) {
            // Character.isWhitespace remains available when Unsafe access is restricted.
        }
        UNSAFE = unsafe;
        VALUE_OFFSET = valueOffset;
        CODER_OFFSET = coderOffset;
    }

    public static boolean isBlankFast(CharSequence input) {
        if (input == null) {
            return true;
        }
        int length = input.length();
        if (length == 0) {
            return true;
        }
        if (input instanceof String && UNSAFE != null) {
            try {
                if (CODER_OFFSET >= 0) {
                    byte[] value = (byte[]) UNSAFE.getObject(input, VALUE_OFFSET);
                    return nativeIsBlank(value, UNSAFE.getByte(input, CODER_OFFSET));
                }
                // JDK 8 treats U+180E as whitespace; the native table follows newer Unicode data.
                if (((String) input).indexOf('\u180E') < 0) {
                    return nativeIsBlankChars((char[]) UNSAFE.getObject(input, VALUE_OFFSET));
                }
            } catch (UnsatisfiedLinkError e) {
                // Support the Java fallback when the native entry point is unavailable.
            }
        }
        for (int i = 0; i < length; i++) {
            if (!Character.isWhitespace(input.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    private static native boolean nativeIsBlank(byte[] value, byte coder);

    private static native boolean nativeIsBlankChars(char[] value);
}
