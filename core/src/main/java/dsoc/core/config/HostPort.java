package dsoc.core.config;

import java.util.Objects;
import java.util.Optional;

/**
 * A network endpoint. The host may be a hostname, an IPv4 literal, or an IPv6 literal (stored
 * without brackets). Names are resolved by the networking layer, not here, so configs never need
 * hardcoded IP addresses.
 */
public record HostPort(String host, int port) {

    public HostPort {
        Objects.requireNonNull(host, "host");
        if (host.isEmpty()) {
            throw new IllegalArgumentException("host must not be empty");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
    }

    /**
     * Parses {@code host:port} or {@code [ipv6-literal]:port}. Bare IPv6 literals must be
     * bracketed. Returns empty if the text is malformed or the port is outside [1, 65535].
     */
    public static Optional<HostPort> parse(String text) {
        final String host;
        final String portText;
        if (text.startsWith("[")) {
            final int close = text.indexOf(']');
            if (close < 0 || close + 1 >= text.length() || text.charAt(close + 1) != ':') {
                return Optional.empty();
            }
            host = text.substring(1, close);
            portText = text.substring(close + 2);
            if (host.indexOf(':') < 0) {
                return Optional.empty(); // Brackets are only for IPv6 literals.
            }
        } else {
            final int colon = text.lastIndexOf(':');
            if (colon < 0) {
                return Optional.empty();
            }
            host = text.substring(0, colon);
            portText = text.substring(colon + 1);
            if (host.indexOf(':') >= 0) {
                return Optional.empty(); // Unbracketed IPv6 literal is ambiguous.
            }
        }
        if (host.isEmpty() || containsAny(host, " \t[]@")) {
            return Optional.empty();
        }
        final Optional<Long> port = Numbers.parseUnsigned(portText);
        if (port.isEmpty() || port.get() < 1 || port.get() > 65535) {
            return Optional.empty();
        }
        return Optional.of(new HostPort(host, port.get().intValue()));
    }

    /** Formats as {@code host:port}, or {@code [host]:port} when the host contains ':'. */
    @Override
    public String toString() {
        return host.indexOf(':') >= 0 ? "[" + host + "]:" + port : host + ":" + port;
    }

    private static boolean containsAny(String text, String chars) {
        for (int i = 0; i < chars.length(); i++) {
            if (text.indexOf(chars.charAt(i)) >= 0) {
                return true;
            }
        }
        return false;
    }
}
