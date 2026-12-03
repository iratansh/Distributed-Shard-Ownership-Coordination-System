package dsoc.net.protocol;

import java.io.Serial;

/** The byte stream is not a valid sequence of frames. The stream cannot be resynchronized. */
public final class FrameFormatException extends Exception {

    @Serial private static final long serialVersionUID = 1L;

    private final FrameError error;

    public FrameFormatException(FrameError error) {
        super(error.description());
        this.error = error;
    }

    public FrameError error() {
        return error;
    }
}
