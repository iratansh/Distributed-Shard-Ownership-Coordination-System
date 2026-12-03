package dsoc.client;

import dsoc.protocol.client.v1.Error;

/**
 * An operation failed. {@link #mayHaveBeenApplied()} says whether a command could still have taken
 * effect: after a timeout it could, and the caller cannot tell; a rejected argument, by contrast,
 * was never applied.
 */
public final class DsocException extends Exception {

    private static final long serialVersionUID = 1L;

    private final Error.Code code;
    private final boolean mayHaveBeenApplied;

    public DsocException(Error.Code code, String message, boolean mayHaveBeenApplied) {
        super(code + ": " + message);
        this.code = code;
        this.mayHaveBeenApplied = mayHaveBeenApplied;
    }

    public Error.Code code() {
        return code;
    }

    /** Whether a command may have taken effect. Always false for reads. */
    public boolean mayHaveBeenApplied() {
        return mayHaveBeenApplied;
    }
}
