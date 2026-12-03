package dsoc.net.protocol;

import java.nio.ByteBuffer;

/**
 * A decoded frame.
 *
 * @param type message type, 0..65535
 * @param payload read-only view of the payload. It points into the decoder's buffer and is valid
 *     only until the decoder is used again; copy it to keep it.
 */
public record Frame(int type, ByteBuffer payload) {}
