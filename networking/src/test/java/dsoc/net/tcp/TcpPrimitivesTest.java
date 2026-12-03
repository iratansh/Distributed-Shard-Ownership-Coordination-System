package dsoc.net.tcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.core.config.HostPort;
import java.net.Inet6Address;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TcpPrimitivesTest {

    // --- SocketAddresses ----------------------------------------------------------

    @Test
    void parsesNumericIpv4() {
        final InetSocketAddress address = SocketAddresses.numeric("10.1.2.3", 7001).orElseThrow();
        assertEquals(7001, address.getPort());
        assertEquals("10.1.2.3:7001", SocketAddresses.format(address));
    }

    @Test
    void parsesNumericIpv6() {
        final InetSocketAddress address = SocketAddresses.numeric("fd00::3", 80).orElseThrow();
        assertTrue(address.getAddress() instanceof Inet6Address);
        assertEquals("[fd00:0:0:0:0:0:0:3]:80", SocketAddresses.format(address));
    }

    @ParameterizedTest
    @ValueSource(strings = {"localhost", "node1", "1.2.3", "", "1.2.3.4.5", "999.1.1.1"})
    void rejectsHostnamesAndGarbage(String host) {
        assertTrue(SocketAddresses.numeric(host, 1).isEmpty(), "host: '" + host + "'");
    }

    // --- Resolver ---------------------------------------------------------------------

    @Test
    void resolvesLocalhost() throws UnknownHostException {
        final List<InetSocketAddress> addresses = Resolver.resolveBlocking(new HostPort("localhost", 7001));
        assertFalse(addresses.isEmpty());
        addresses.forEach(address -> assertEquals(7001, address.getPort()));
    }

    @Test
    void reportsUnknownHost() {
        // .invalid is reserved and never resolves (RFC 2606).
        assertThrows(UnknownHostException.class,
                () -> Resolver.resolveBlocking(new HostPort("no-such-host.invalid", 1)));
    }

    // --- Backoff -------------------------------------------------------------------------

    @Test
    void delaysDoubleWithinJitterBoundsAndCap() {
        final Backoff backoff = new Backoff(new Backoff.Options(Duration.ofMillis(100), Duration.ofMillis(1000)), 1);
        for (final long base : new long[] {100, 200, 400, 800, 1000, 1000}) {
            final long delay = backoff.next().toMillis();
            assertTrue(delay >= base / 2 && delay <= base, "delay " + delay + " for base " + base);
        }
    }

    @Test
    void resetReturnsToInitialDelay() {
        final Backoff backoff = new Backoff(new Backoff.Options(Duration.ofMillis(100), Duration.ofSeconds(10)), 2);
        for (int i = 0; i < 5; i++) {
            backoff.next();
        }
        backoff.reset();
        assertTrue(backoff.next().toMillis() <= 100);
    }

    @Test
    void sameSeedGivesSameSequence() {
        final Backoff.Options options = new Backoff.Options(Duration.ofMillis(50), Duration.ofSeconds(5));
        final Backoff a = new Backoff(options, 42);
        final Backoff b = new Backoff(options, 42);
        for (int i = 0; i < 10; i++) {
            assertEquals(a.next(), b.next());
        }
    }

    @Test
    void clampsNonPositiveInitialDelay() {
        final Backoff backoff = new Backoff(new Backoff.Options(Duration.ZERO, Duration.ZERO), 3);
        assertTrue(backoff.next().toMillis() <= 1);
    }
}
