package dsoc.net.connection;

public enum SendResult {
    /** Written or queued in full. */
    QUEUED,
    /** Would exceed maxOutboundBytes; nothing was queued. */
    BACKPRESSURE,
    /** Payload exceeds maxFramePayload; nothing was queued. */
    TOO_LARGE,
    /** The connection is closed. */
    CLOSED,
}
