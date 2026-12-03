package dsoc.tools.echo;

import dsoc.core.logging.Logger;
import dsoc.net.connection.Connection;
import dsoc.net.connection.ConnectionOptions;
import dsoc.net.connection.SendResult;
import dsoc.net.io.EventLoop;
import dsoc.net.tcp.TcpListener;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Accepts connections and sends every frame straight back. Used by the dsoc-echo demo and the
 * networking integration tests. Loop-thread only.
 */
public final class EchoServer implements AutoCloseable {

    private final EventLoop loop;
    private final ConnectionOptions options;
    private final Logger log;
    private final TcpListener listener;
    private final Set<Connection> connections = Collections.newSetFromMap(new IdentityHashMap<>());
    private long framesEchoed;

    public EchoServer(EventLoop loop, ConnectionOptions options, Logger log) {
        this.loop = loop;
        this.options = options;
        this.log = log;
        this.listener = new TcpListener(loop, log);
    }

    public void start(InetSocketAddress address) throws IOException {
        listener.listen(address, this::onAccept);
    }

    /** Stops listening and closes every connection. */
    @Override
    public void close() {
        listener.close();
        closeConnections();
    }

    /** Closes every connection but keeps listening. */
    public void closeConnections() {
        final List<Connection> current = new ArrayList<>(connections);
        connections.clear();
        current.forEach(Connection::close);
    }

    public Optional<InetSocketAddress> address() {
        return listener.localAddress();
    }

    public int connectionCount() {
        return connections.size();
    }

    public long framesEchoed() {
        return framesEchoed;
    }

    private void onAccept(SocketChannel channel) {
        final Connection connection = Connection.open(
                loop,
                channel,
                options,
                new Connection.Callbacks(
                        (conn, frame) -> {
                            framesEchoed++;
                            if (conn.send(frame.type(), frame.payload()) != SendResult.QUEUED) {
                                // A client that does not read its replies gets disconnected.
                                conn.close();
                            }
                        },
                        (conn, reason, cause) -> connections.remove(conn)),
                log);
        if (connection.isOpen()) {
            connections.add(connection);
        }
    }
}
