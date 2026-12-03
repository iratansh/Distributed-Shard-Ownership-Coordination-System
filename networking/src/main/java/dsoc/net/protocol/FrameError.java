package dsoc.net.protocol;

public enum FrameError {
    BAD_MAGIC("bad magic"),
    UNSUPPORTED_VERSION("unsupported protocol version"),
    NONZERO_RESERVED("non-zero reserved field"),
    PAYLOAD_TOO_LARGE("payload too large");

    private final String description;

    FrameError(String description) {
        this.description = description;
    }

    public String description() {
        return description;
    }
}
