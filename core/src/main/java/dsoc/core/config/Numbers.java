package dsoc.core.config;

import java.util.Optional;

final class Numbers {

    private Numbers() {}

    /**
     * Parses a non-negative decimal integer made only of ASCII digits (no sign, no whitespace).
     * Returns empty if the text is not such a number or exceeds {@link Long#MAX_VALUE}.
     */
    static Optional<Long> parseUnsigned(String text) {
        if (text.isEmpty()) {
            return Optional.empty();
        }
        for (int i = 0; i < text.length(); i++) {
            final char c = text.charAt(i);
            if (c < '0' || c > '9') {
                return Optional.empty();
            }
        }
        try {
            return Optional.of(Long.parseLong(text));
        } catch (NumberFormatException overflow) {
            return Optional.empty();
        }
    }
}
