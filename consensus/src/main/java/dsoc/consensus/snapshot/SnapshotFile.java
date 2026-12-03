package dsoc.consensus.snapshot;

import com.google.protobuf.InvalidProtocolBufferException;
import dsoc.protocol.statemachine.v1.StateSnapshot;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.zip.CRC32C;
import org.apache.ratis.io.MD5Hash;

/**
 * Durable state-machine snapshot files.
 *
 * <p>File layout (big-endian):
 *
 * <pre>
 * offset  size  field
 * 0       8     magic "DSOCSNAP"
 * 8       4     format version (1)
 * 12      8     term of the last included log entry
 * 20      8     index of the last included log entry
 * 28      4     payload length
 * 32      n     payload: StateSnapshot (protobuf)
 * 32+n    4     CRC32C of bytes [0, 32+n)
 * </pre>
 *
 * <p>Files follow Ratis's {@code SimpleStateMachineStorage} conventions: the data file is named
 * {@code snapshot.<term>_<index>} and a companion {@code snapshot.<term>_<index>.md5} marks the
 * snapshot complete. Ratis prefers the newest snapshot that has an MD5 file, and sends the MD5
 * with the snapshot when a lagging follower needs it.
 *
 * <p>Write protocol, so a crash at any point leaves either the previous snapshot as the newest
 * complete one, or the new one fully durable:
 *
 * <ol>
 *   <li>write the data to {@code <name>.tmp} and {@code fsync} it;
 *   <li>atomically rename it to {@code <name>} and {@code fsync} the directory;
 *   <li>write {@code <name>.md5.tmp}, {@code fsync}, rename to {@code <name>.md5}, {@code fsync}
 *       the directory.
 * </ol>
 *
 * <p>Only after step 3 may the caller report the snapshot to Ratis, which can then purge the log
 * entries it covers. (Ratis's own MD5 helper does not fsync, so it is not used for writing.)
 *
 * <p>On macOS, {@code fsync} does not flush the drive's write cache; durability holds on Linux.
 */
public final class SnapshotFile {

    static final byte[] MAGIC = "DSOCSNAP".getBytes(StandardCharsets.US_ASCII);
    static final int VERSION = 1;
    static final int HEADER_SIZE = 32;
    static final int TRAILER_SIZE = 4;
    static final String TMP_SUFFIX = ".tmp";
    static final String MD5_SUFFIX = ".md5";

    /** Points in {@link #write} where a test can simulate a crash. */
    enum Step {
        DATA_WRITTEN,
        DATA_SYNCED,
        DATA_RENAMED,
        MD5_WRITTEN,
        MD5_RENAMED
    }

    /** Test hook: called as each step completes; throwing simulates a crash there. */
    @FunctionalInterface
    interface StepListener {
        void completed(Step step) throws IOException;
    }

    /** A complete snapshot on disk. */
    public record Written(Path file, MD5Hash md5) {}

    /** The file contents are not a valid snapshot (corruption, truncation or a misnamed file). */
    public static final class CorruptSnapshotException extends IOException {
        private static final long serialVersionUID = 1L;

        public CorruptSnapshotException(Path file, String problem) {
            super("corrupt snapshot " + file + ": " + problem);
        }
    }

    private SnapshotFile() {}

    /** Writes {@code snapshot} durably to {@code target} with the protocol described above. */
    public static Written write(File target, long term, long index, StateSnapshot snapshot) throws IOException {
        return write(target, term, index, snapshot, step -> {});
    }

    static Written write(File target, long term, long index, StateSnapshot snapshot, StepListener listener)
            throws IOException {
        final Path file = target.toPath();
        final Path dir = file.toAbsolutePath().getParent();
        Files.createDirectories(dir);

        final byte[] contents = encode(term, index, snapshot);
        final Path dataTmp = dir.resolve(file.getFileName() + TMP_SUFFIX);
        writeAndSync(dataTmp, contents, listener, Step.DATA_WRITTEN);
        listener.completed(Step.DATA_SYNCED);
        Files.move(dataTmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        syncDirectory(dir);
        listener.completed(Step.DATA_RENAMED);

        final MD5Hash md5 = MD5Hash.newInstance(md5(contents));
        final Path md5File = dir.resolve(file.getFileName() + MD5_SUFFIX);
        final Path md5Tmp = dir.resolve(md5File.getFileName() + TMP_SUFFIX);
        // Format read by Ratis's MD5FileUtil: "<32 hex digits> *<file name>".
        final byte[] md5Line = (md5 + " *" + file.getFileName() + "\n").getBytes(StandardCharsets.UTF_8);
        writeAndSync(md5Tmp, md5Line, listener, Step.MD5_WRITTEN);
        Files.move(md5Tmp, md5File, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        syncDirectory(dir);
        listener.completed(Step.MD5_RENAMED);
        return new Written(file, md5);
    }

    /**
     * Reads and verifies a snapshot file.
     *
     * @throws CorruptSnapshotException if the checksum, header or payload is invalid, or the file's
     *     term/index differ from the expected ones (taken from its name)
     */
    public static StateSnapshot read(Path file, long expectedTerm, long expectedIndex) throws IOException {
        final byte[] contents = Files.readAllBytes(file);
        if (contents.length < HEADER_SIZE + TRAILER_SIZE) {
            throw new CorruptSnapshotException(file, "file is too short (" + contents.length + " bytes)");
        }
        final ByteBuffer buffer = ByteBuffer.wrap(contents).order(ByteOrder.BIG_ENDIAN);
        final int crcOffset = contents.length - TRAILER_SIZE;
        final CRC32C crc = new CRC32C();
        crc.update(contents, 0, crcOffset);
        if ((int) crc.getValue() != buffer.getInt(crcOffset)) {
            throw new CorruptSnapshotException(file, "checksum mismatch");
        }
        if (!Arrays.equals(contents, 0, MAGIC.length, MAGIC, 0, MAGIC.length)) {
            throw new CorruptSnapshotException(file, "bad magic");
        }
        final int version = buffer.getInt(8);
        if (version != VERSION) {
            throw new CorruptSnapshotException(file, "unsupported format version " + version);
        }
        final long term = buffer.getLong(12);
        final long index = buffer.getLong(20);
        if (term != expectedTerm || index != expectedIndex) {
            throw new CorruptSnapshotException(file, "contains term " + term + " index " + index
                    + " but its name says term " + expectedTerm + " index " + expectedIndex);
        }
        final int payloadLength = buffer.getInt(28);
        if (payloadLength != crcOffset - HEADER_SIZE) {
            throw new CorruptSnapshotException(file, "payload length " + payloadLength + " does not match file size");
        }
        try {
            return StateSnapshot.parseFrom(ByteBuffer.wrap(contents, HEADER_SIZE, payloadLength));
        } catch (InvalidProtocolBufferException e) {
            throw new CorruptSnapshotException(file, "cannot decode payload: " + e.getMessage());
        }
    }

    /** Deletes leftover {@code *.tmp} files from interrupted writes. Returns how many were removed. */
    public static int deleteTemporaryFiles(Path dir) throws IOException {
        if (!Files.isDirectory(dir)) {
            return 0;
        }
        int removed = 0;
        try (var files = Files.newDirectoryStream(dir, "*" + TMP_SUFFIX)) {
            for (final Path file : files) {
                Files.deleteIfExists(file);
                removed++;
            }
        }
        return removed;
    }

    static byte[] encode(long term, long index, StateSnapshot snapshot) {
        final byte[] payload = snapshot.toByteArray();
        final ByteBuffer buffer = ByteBuffer.allocate(HEADER_SIZE + payload.length + TRAILER_SIZE)
                .order(ByteOrder.BIG_ENDIAN);
        buffer.put(MAGIC).putInt(VERSION).putLong(term).putLong(index).putInt(payload.length).put(payload);
        final CRC32C crc = new CRC32C();
        crc.update(buffer.array(), 0, buffer.position());
        buffer.putInt((int) crc.getValue());
        return buffer.array();
    }

    private static void writeAndSync(Path path, byte[] contents, StepListener listener, Step written)
            throws IOException {
        try (FileChannel channel = FileChannel.open(
                path, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            final ByteBuffer buffer = ByteBuffer.wrap(contents);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            listener.completed(written);
            channel.force(true);
        }
    }

    /** Makes a rename in {@code dir} durable (Linux; on macOS this is best effort). */
    private static void syncDirectory(Path dir) throws IOException {
        try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static byte[] md5(byte[] contents) {
        try {
            return MessageDigest.getInstance("MD5").digest(contents);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 is required by every Java platform", e);
        }
    }
}
