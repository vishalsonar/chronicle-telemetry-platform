package io.github.telemetry.common.util;

public final class TextUtils {

    private TextUtils() {
    }

    public static String stripTrailingNewlines(String value) {
        if (value == null || value.isEmpty()) {
            return value;
        }
        int end = value.length();
        while (end > 0) {
            char c = value.charAt(end - 1);
            if (c == '\n' || c == '\r') {
                end--;
            } else {
                break;
            }
        }
        return end == value.length() ? value : value.substring(0, end);
    }
}
