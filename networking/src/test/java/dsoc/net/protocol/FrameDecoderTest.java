package dsoc.net.protocol;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class FrameDecoderTest {

    private static byte[] encodeFrame(int type, byte[] payload) {
        final byte[] frame = new byte[FrameFormat.HEADER_SIZE + payload.length];
        FrameFormat.encodeHeader(frame, 0, type, payload.length);
        System.arraycopy(payload, 0, frame, FrameFormat.HEADER_SIZE, payload.length);
        return frame;
    }

    private static byte[] bytesOf(Frame frame) {
        final byte[] out = new byte[frame.payload().remaining()];
        frame.payload().duplicate().get(out);
        return out;
    }

    private static byte[] randomBytes(SplittableRandom random, int size) {
        final byte[] out = new byte[size];
        random.nextBytes(out);
        return out;
    }

    @Test
    void encodesLittleEndianHeaderLayout() {
        final byte[] header = new byte[FrameFormat.HEADER_SIZE];
        FrameFormat.encodeHeader(header, 0, 0x0102, 0x0A0B0C0D);
        final int[] expected = {
            0x43, 0x4F, 0x53, 0x44, // magic "DSOC" (0x44534F43)
            0x01, 0x00, // version 1
            0x02, 0x01, // type
            0x0D, 0x0C, 0x0B, 0x0A, // payload length
            0x00, 0x00, 0x00, 0x00, // reserved
        };
        for (int i = 0; i < expected.length; i++) {
            assertEquals(expected[i], header[i] & 0xFF, "byte " + i);
        }
    }

    @Test
    void rejectsOutOfRangeMessageType() {
        assertThrows(IllegalArgumentException.class, () -> FrameFormat.encodeHeader(0x1_0000, 0));
        assertThrows(IllegalArgumentException.class, () -> FrameFormat.encodeHeader(-1, 0));
    }

    @Test
    void decodesSingleFrame() throws FrameFormatException {
        final FrameDecoder decoder = new FrameDecoder();
        final byte[] payload = {1, 2, 3};
        decoder.append(encodeFrame(42, payload));

        final Frame frame = decoder.next();
        assertNotNull(frame);
        assertEquals(42, frame.type());
        assertArrayEquals(payload, bytesOf(frame));
        assertTrue(frame.payload().isReadOnly());
        assertNull(decoder.next());
        assertEquals(0, decoder.bufferedBytes());
    }

    @Test
    void decodesMaximumMessageTypeAsUnsigned() throws FrameFormatException {
        final FrameDecoder decoder = new FrameDecoder();
        decoder.append(encodeFrame(0xFFFF, new byte[0]));
        assertEquals(0xFFFF, decoder.next().type());
    }

    @Test
    void decodesEmptyPayload() throws FrameFormatException {
        final FrameDecoder decoder = new FrameDecoder();
        decoder.append(encodeFrame(7, new byte[0]));
        final Frame frame = decoder.next();
        assertEquals(7, frame.type());
        assertEquals(0, frame.payload().remaining());
    }

    @Test
    void decodesByteAtATime() throws FrameFormatException {
        final FrameDecoder decoder = new FrameDecoder();
        final byte[] payload = new byte[100];
        Arrays.fill(payload, (byte) 0xAB);
        final byte[] encoded = encodeFrame(9, payload);
        for (int i = 0; i + 1 < encoded.length; i++) {
            decoder.append(encoded, i, 1);
            assertNull(decoder.next(), "after byte " + i);
        }
        decoder.append(encoded, encoded.length - 1, 1);
        assertArrayEquals(payload, bytesOf(decoder.next()));
    }

    @Test
    void decodesMultipleFramesFromOneChunk() throws FrameFormatException {
        final FrameDecoder decoder = new FrameDecoder();
        final ByteArrayOutputStream chunk = new ByteArrayOutputStream();
        for (int type = 1; type <= 3; type++) {
            chunk.writeBytes(encodeFrame(type, new byte[type]));
        }
        decoder.append(chunk.toByteArray());
        for (int type = 1; type <= 3; type++) {
            final Frame frame = decoder.next();
            assertEquals(type, frame.type());
            assertEquals(type, frame.payload().remaining());
        }
        assertNull(decoder.next());
    }

    @Test
    void rejectsMalformedHeaders() {
        record Corruption(int offset, byte value, FrameError expected) {}
        final List<Corruption> cases = List.of(
                new Corruption(0, (byte) 0x00, FrameError.BAD_MAGIC),
                new Corruption(4, (byte) 0x02, FrameError.UNSUPPORTED_VERSION),
                new Corruption(12, (byte) 0x01, FrameError.NONZERO_RESERVED),
                new Corruption(15, (byte) 0x80, FrameError.NONZERO_RESERVED));
        for (final Corruption c : cases) {
            final byte[] encoded = encodeFrame(1, new byte[] {1});
            encoded[c.offset()] = c.value();
            final FrameDecoder decoder = new FrameDecoder();
            decoder.append(encoded);
            final FrameFormatException e = assertThrows(FrameFormatException.class, decoder::next);
            assertEquals(c.expected(), e.error(), "offset " + c.offset());
            assertEquals(Optional.of(c.expected()), decoder.error());
        }
    }

    @Test
    void rejectsOversizedPayloadFromHeaderAlone() {
        final FrameDecoder decoder = new FrameDecoder(1024);
        final byte[] header = new byte[FrameFormat.HEADER_SIZE];
        FrameFormat.encodeHeader(header, 0, 1, 1025);
        decoder.append(header); // No payload bytes sent.
        assertEquals(FrameError.PAYLOAD_TOO_LARGE, assertThrows(FrameFormatException.class, decoder::next).error());
    }

    @Test
    void rejectsLengthAboveSignedIntRange() {
        final FrameDecoder decoder = new FrameDecoder();
        final byte[] header = new byte[FrameFormat.HEADER_SIZE];
        FrameFormat.encodeHeader(header, 0, 1, 0);
        header[11] = (byte) 0xFF; // Length 0xFF000000: negative as a signed int.
        decoder.append(header);
        assertEquals(FrameError.PAYLOAD_TOO_LARGE, assertThrows(FrameFormatException.class, decoder::next).error());
    }

    @Test
    void acceptsPayloadAtLimit() throws FrameFormatException {
        final FrameDecoder decoder = new FrameDecoder(16);
        decoder.append(encodeFrame(1, new byte[16]));
        assertNotNull(decoder.next());
    }

    @Test
    void errorsAreSticky() {
        final FrameDecoder decoder = new FrameDecoder();
        final byte[] bad = encodeFrame(1, new byte[0]);
        bad[0] = 0;
        decoder.append(bad);
        assertThrows(FrameFormatException.class, decoder::next);
        decoder.append(encodeFrame(1, new byte[0]));
        assertThrows(FrameFormatException.class, decoder::next);
    }

    /** Property: any sequence of frames, split into arbitrary chunks, decodes back exactly. */
    @Test
    void arbitraryChunkingRoundTrips() throws FrameFormatException {
        final SplittableRandom random = new SplittableRandom(12345);
        for (int iteration = 0; iteration < 500; iteration++) {
            final List<Integer> types = new ArrayList<>();
            final List<byte[]> payloads = new ArrayList<>();
            final ByteArrayOutputStream stream = new ByteArrayOutputStream();
            final int count = random.nextInt(1, 21);
            for (int i = 0; i < count; i++) {
                final int type = random.nextInt(0, FrameFormat.MAX_MESSAGE_TYPE + 1);
                final byte[] payload = randomBytes(random, random.nextInt(0, 3001));
                types.add(type);
                payloads.add(payload);
                stream.writeBytes(encodeFrame(type, payload));
            }
            final byte[] bytes = stream.toByteArray();

            final FrameDecoder decoder = new FrameDecoder();
            int decoded = 0;
            int pos = 0;
            while (pos < bytes.length) {
                final int chunk = Math.min(bytes.length - pos, random.nextInt(1, 701));
                decoder.append(bytes, pos, chunk);
                pos += chunk;
                Frame frame;
                while ((frame = decoder.next()) != null) {
                    assertTrue(decoded < count, "iteration " + iteration);
                    assertEquals(types.get(decoded), frame.type());
                    assertArrayEquals(payloads.get(decoded), bytesOf(frame));
                    decoded++;
                }
            }
            assertEquals(count, decoded, "iteration " + iteration);
            assertEquals(0, decoder.bufferedBytes());
        }
    }

    /** Robustness: random input never throws anything but FrameFormatException. */
    @Test
    void randomInputIsHandledSafely() {
        final SplittableRandom random = new SplittableRandom(777);
        final int limit = 4096;
        for (int iteration = 0; iteration < 2000; iteration++) {
            final FrameDecoder decoder = new FrameDecoder(limit);
            // Start some inputs with a valid header so deeper paths are reached.
            if (iteration % 2 == 0) {
                final byte[] header = new byte[FrameFormat.HEADER_SIZE];
                FrameFormat.encodeHeader(header, 0, 1, random.nextInt(0, 2 * limit + 1));
                decoder.append(header);
            }
            decoder.append(randomBytes(random, random.nextInt(0, 201)));
            try {
                for (int i = 0; i < 100; i++) {
                    final Frame frame = decoder.next();
                    if (frame == null) {
                        break;
                    }
                    assertTrue(frame.payload().remaining() <= limit);
                }
            } catch (FrameFormatException expected) {
                // Fine: malformed input is reported, not crashed on.
            }
        }
    }
}
