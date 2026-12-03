package dsoc.client;

import com.google.protobuf.ByteString;

/**
 * A register's value and revision, as read.
 *
 * @param found whether the register exists
 * @param value its value (empty if not found)
 * @param revision its revision, the log index of its last write (0 if not found)
 */
public record Versioned(boolean found, ByteString value, long revision) {

    public String valueUtf8() {
        return value.toStringUtf8();
    }
}
