package dsoc.net.protocol;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Frame layout (docs/decisions/0002-wire-format.md), all integers little-endian:
 *
 * <pre>
 *   offset  size  field
 *   0       4     magic      MAGIC
 *   4       2     version    VERSION
 *   6       2     type       message type (unsigned 16-bit)
 *   8       4     length     payload length in bytes (excludes header)
 *   12      4     reserved   must be 0
 *   16      ...   payload
 * </pre>
 */
public final class FrameFormat {

    public static final int MAGIC = 0x44534F43; // "DSOC"
    public static final int VERSION = 1;
    public static final int HEADER_SIZE = 16;
    public static final int DEFAULT_MAX_PAYLOAD = 16 * 1024 * 1024;
    public static final int MAX_MESSAGE_TYPE = 0xFFFF;

    private static final VarHandle INT_LE =
            MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle SHORT_LE =
            MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);

    private FrameFormat() {}

    /** Writes a 16-byte header for {@code type} and {@code payloadSize} at {@code offset}. */
    public static void encodeHeader(byte[] dst, int offset, int type, int payloadSize) {
        if (type < 0 || type > MAX_MESSAGE_TYPE) {
            throw new IllegalArgumentException("message type out of range: " + type);
        }
        if (payloadSize < 0) {
            throw new IllegalArgumentException("negative payload size");
        }
        INT_LE.set(dst, offset, MAGIC);
        SHORT_LE.set(dst, offset + 4, (short) VERSION);
        SHORT_LE.set(dst, offset + 6, (short) type);
        INT_LE.set(dst, offset + 8, payloadSize);
        INT_LE.set(dst, offset + 12, 0);
    }

    /** A new buffer holding the header, positioned at 0 and ready to write to a channel. */
    public static ByteBuffer encodeHeader(int type, int payloadSize) {
        final byte[] header = new byte[HEADER_SIZE];
        encodeHeader(header, 0, type, payloadSize);
        return ByteBuffer.wrap(header);
    }

    static int readInt(byte[] src, int offset) {
        return (int) INT_LE.get(src, offset);
    }

    static int readUnsignedShort(byte[] src, int offset) {
        return Short.toUnsignedInt((short) SHORT_LE.get(src, offset));
    }
}
