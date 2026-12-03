package dsoc.net.tcp;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.Optional;
import java.util.regex.Pattern;

/** Helpers for numeric socket addresses. */
public final class SocketAddresses {

    private static final Pattern DOTTED_QUAD = Pattern.compile("\\d{1,3}(\\.\\d{1,3}){3}");

    private SocketAddresses() {}

    /**
     * Parses a numeric IPv4 ({@code a.b.c.d}) or IPv6 literal (without brackets). Never performs
     * DNS lookups, so it is safe on the event-loop thread. Returns empty for host names; use
     * {@link Resolver} for those.
     */
    public static Optional<InetSocketAddress> numeric(String host, int port) {
        try {
            final InetAddress address;
            if (host.indexOf(':') >= 0) {
                address = Inet6Address.ofLiteral(host);
            } else if (DOTTED_QUAD.matcher(host).matches()) {
                address = Inet4Address.ofLiteral(host);
            } else {
                return Optional.empty();
            }
            return Optional.of(new InetSocketAddress(address, port));
        } catch (IllegalArgumentException notALiteral) {
            return Optional.empty();
        }
    }

    /** Formats as {@code 1.2.3.4:80} or {@code [::1]:80}. */
    public static String format(SocketAddress address) {
        if (!(address instanceof InetSocketAddress inet)) {
            return String.valueOf(address);
        }
        final InetAddress ip = inet.getAddress();
        final String host = ip != null ? ip.getHostAddress() : inet.getHostString();
        return ip instanceof Inet6Address ? "[" + host + "]:" + inet.getPort() : host + ":" + inet.getPort();
    }
}
