package dsoc.core.config;

import java.io.Serial;
import java.util.List;

/**
 * Thrown when a configuration cannot be loaded. Holds every problem found, so an operator can fix
 * them all at once.
 */
public final class ConfigException extends Exception {

    @Serial private static final long serialVersionUID = 1L;

    @SuppressWarnings("serial") // Immutable list; exceptions are not serialized in this system.
    private final List<String> errors;

    public ConfigException(List<String> errors) {
        super(String.join("\n", errors));
        this.errors = List.copyOf(errors);
    }

    public List<String> errors() {
        return errors;
    }
}
