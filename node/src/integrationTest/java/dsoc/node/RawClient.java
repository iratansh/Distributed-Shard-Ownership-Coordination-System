package dsoc.node;

import com.google.protobuf.MessageLite;
import dsoc.net.protocol.Frame;
import dsoc.net.protocol.FrameDecoder;
import dsoc.net.protocol.FrameFormat;
import dsoc.net.protocol.FrameFormatException;
import dsoc.protocol.client.v1.Hello;
import dsoc.protocol.client.v1.HelloReply;
import dsoc.protocol.client.v1.MessageType;
import dsoc.protocol.client.v1.Request;
import dsoc.protocol.client.v1.Response;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;

/**
 * A bare client-protocol connection to one node, for tests that must control exactly which
 * request goes where (for example, resending an identical request to a new leader). No retries,
 * no sessions of its own.
 */
final class RawClient implements AutoCloseable {

    private final Socket socket = new Socket();
    private final InputStream in;
    private final OutputStream out;
    private final FrameDecoder decoder = new FrameDecoder();
    private final HelloReply welcome;
    private long nextRequestId = 1;

    RawClient(InetSocketAddress address, String clusterId) throws IOException {
        this(address, clusterId, 1);
    }

    RawClient(InetSocketAddress address, String clusterId, int protocolVersion) throws IOException {
        socket.connect(address, 2_000);
        socket.setSoTimeout(10_000);
        in = socket.getInputStream();
        out = socket.getOutputStream();
        write(MessageType.HELLO, Hello.newBuilder().setProtocolVersion(protocolVersion).setClusterId(clusterId).build());
        welcome = HelloReply.parseFrom(read(MessageType.HELLO_REPLY).payload());
    }

    HelloReply welcome() {
        return welcome;
    }

    /** Sends {@code request} (its request ID is assigned here) and waits for the response. */
    Response send(Request.Builder request) throws IOException {
        final long id = nextRequestId++;
        write(MessageType.REQUEST, request.setRequestId(id).build());
        final Response response = Response.parseFrom(read(MessageType.RESPONSE).payload());
        if (response.getRequestId() != id) {
            throw new IOException("response to request " + response.getRequestId() + ", expected " + id);
        }
        return response;
    }

    private void write(MessageType type, MessageLite message) throws IOException {
        final byte[] payload = message.toByteArray();
        final byte[] frame = new byte[FrameFormat.HEADER_SIZE + payload.length];
        FrameFormat.encodeHeader(frame, 0, type.getNumber(), payload.length);
        System.arraycopy(payload, 0, frame, FrameFormat.HEADER_SIZE, payload.length);
        out.write(frame);
        out.flush();
    }

    private Frame read(MessageType expected) throws IOException {
        final byte[] buffer = new byte[4096];
        while (true) {
            final Frame frame;
            try {
                frame = decoder.next();
            } catch (FrameFormatException e) {
                throw new IOException(e);
            }
            if (frame != null) {
                if (frame.type() != expected.getNumber()) {
                    throw new IOException("expected " + expected + ", got type " + frame.type());
                }
                return frame;
            }
            final int read = in.read(buffer);
            if (read < 0) {
                throw new EOFException("connection closed");
            }
            decoder.append(buffer, 0, read);
        }
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
