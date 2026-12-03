package dsoc.client;

import com.google.protobuf.MessageLite;
import dsoc.net.protocol.Frame;
import dsoc.net.protocol.FrameDecoder;
import dsoc.net.protocol.FrameFormat;
import dsoc.net.protocol.FrameFormatException;
import dsoc.protocol.client.v1.Hello;
import dsoc.protocol.client.v1.HelloReply;
import dsoc.protocol.client.v1.MessageType;
import dsoc.protocol.client.v1.OwnerResult;
import dsoc.protocol.client.v1.Request;
import dsoc.protocol.client.v1.Response;
import dsoc.protocol.client.v1.WatchEvent;
import dsoc.protocol.client.v1.WatchOwnershipRequest;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Follows the owner of one resource ({@code WatchOwnership}, ROADMAP M7) and reports changes.
 *
 * <p><b>Not linearizable.</b> Events reflect what one node has applied, so they can lag behind the
 * cluster, and intermediate owners can be skipped. Use them to react (for example, to try to
 * acquire a lease that was released), never as proof of ownership: only a {@link LeaseGrant} and
 * its fencing token are that.
 *
 * <p>Runs its own thread and connection, to any node. The node re-sends the current state every
 * 2 s; after 6 s without a message the watcher reconnects to the next node. Events older than one
 * already delivered (by log index) are ignored, so a lagging node cannot move the owner back.
 *
 * <p>Thread-safe. The listener is called on the watcher's thread, one event at a time.
 */
public final class OwnershipWatcher implements AutoCloseable {

    /** Receives changes. */
    @FunctionalInterface
    public interface Listener {
        /**
         * The owner is now {@code owner} (empty: free), as of log index {@code asOfIndex}.
         */
        void ownerChanged(Optional<LeaseOwner> owner, long asOfIndex);
    }

    private static final int READ_TIMEOUT_MS = 6_000;
    private static final int CONNECT_TIMEOUT_MS = 1_000;

    private final String clusterId;
    private final List<InetSocketAddress> nodes;
    private final String resource;
    private final Listener listener;
    private final Thread thread;
    private volatile boolean closed;
    private volatile Socket socket;

    // Watcher thread only.
    private long lastIndex = -1;
    private Optional<LeaseOwner> lastOwner;
    private int rotation;

    public OwnershipWatcher(String clusterId, Map<Long, InetSocketAddress> nodes, String resource, Listener listener) {
        this.clusterId = Objects.requireNonNull(clusterId);
        this.nodes = new ArrayList<>(new TreeMap<>(nodes).values());
        if (this.nodes.isEmpty()) {
            throw new IllegalArgumentException("no nodes");
        }
        this.resource = Objects.requireNonNull(resource);
        this.listener = Objects.requireNonNull(listener);
        this.thread = Thread.ofPlatform().name("dsoc-watch-" + resource).daemon().start(this::run);
    }

    @Override
    public void close() {
        closed = true;
        final Socket current = socket;
        if (current != null) {
            closeQuietly(current);
        }
        try {
            thread.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void run() {
        long backoffMs = 100;
        while (!closed) {
            final InetSocketAddress address = nodes.get(Math.floorMod(rotation++, nodes.size()));
            try (Socket connection = new Socket()) {
                socket = connection;
                connection.connect(address, CONNECT_TIMEOUT_MS);
                connection.setSoTimeout(READ_TIMEOUT_MS);
                watch(connection);
            } catch (IOException | FrameFormatException | RuntimeException e) {
                // Try the next node after a pause.
            } finally {
                socket = null;
            }
            if (closed) {
                return;
            }
            try {
                Thread.sleep(backoffMs);
            } catch (InterruptedException e) {
                return;
            }
            backoffMs = Math.min(2_000, backoffMs * 2);
        }
    }

    private void watch(Socket connection) throws IOException, FrameFormatException {
        final InputStream in = connection.getInputStream();
        final OutputStream out = connection.getOutputStream();
        final FrameDecoder decoder = new FrameDecoder();
        write(out, MessageType.HELLO, Hello.newBuilder().setProtocolVersion(1).setClusterId(clusterId).build());
        final HelloReply reply = HelloReply.parseFrom(read(in, decoder, MessageType.HELLO_REPLY).payload());
        if (reply.hasError()) {
            throw new IOException("handshake refused: " + reply.getError().getCode());
        }
        write(out, MessageType.REQUEST, Request.newBuilder()
                .setRequestId(1)
                .setWatchOwnership(WatchOwnershipRequest.newBuilder().setResource(resource))
                .build());
        while (!closed) {
            final Frame frame = read(in, decoder, null);
            if (frame.type() == MessageType.RESPONSE_VALUE) {
                final Response response = Response.parseFrom(frame.payload());
                if (response.hasError()) {
                    throw new IOException("watch refused: " + response.getError().getCode());
                }
                deliver(response.getOwner());
            } else if (frame.type() == MessageType.WATCH_EVENT_VALUE) {
                deliver(WatchEvent.parseFrom(frame.payload()).getOwner());
            } else {
                throw new IOException("unexpected message type " + frame.type());
            }
        }
    }

    private void deliver(OwnerResult result) {
        if (result.getAsOfIndex() < lastIndex) {
            return; // Older than what was already delivered (a lagging node).
        }
        lastIndex = result.getAsOfIndex();
        final Optional<LeaseOwner> owner = result.getHeld()
                ? Optional.of(DsocClient.owner(result.getLease()))
                : Optional.empty();
        if (owner.equals(lastOwner)) {
            return;
        }
        lastOwner = owner;
        listener.ownerChanged(owner, result.getAsOfIndex());
    }

    private static Frame read(InputStream in, FrameDecoder decoder, MessageType expected)
            throws IOException, FrameFormatException {
        final byte[] buffer = new byte[4096];
        while (true) {
            final Frame frame = decoder.next();
            if (frame != null) {
                if (expected != null && frame.type() != expected.getNumber()) {
                    throw new IOException("expected " + expected + ", got type " + frame.type());
                }
                return frame;
            }
            final int n = in.read(buffer);
            if (n < 0) {
                throw new EOFException("connection closed");
            }
            decoder.append(buffer, 0, n);
        }
    }

    private static void write(OutputStream out, MessageType type, MessageLite message) throws IOException {
        final byte[] payload = message.toByteArray();
        final byte[] frame = new byte[FrameFormat.HEADER_SIZE + payload.length];
        FrameFormat.encodeHeader(frame, 0, type.getNumber(), payload.length);
        System.arraycopy(payload, 0, frame, FrameFormat.HEADER_SIZE, payload.length);
        out.write(frame);
        out.flush();
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException e) {
            // Nothing to do.
        }
    }
}
