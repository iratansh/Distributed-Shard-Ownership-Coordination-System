package dsoc.net.connection;

public enum CloseReason {
    /** close() was called. */
    LOCAL,
    /** The peer closed its end (end of stream). */
    PEER_CLOSED,
    /** A socket error such as a connection reset. */
    IO_ERROR,
    /** The peer sent bytes that are not a valid frame. */
    PROTOCOL_ERROR,
    /** Nothing was received within the idle timeout. */
    IDLE_TIMEOUT,
}
