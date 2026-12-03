package dsoc.consensus.snapshot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import dsoc.protocol.statemachine.v1.RegisterEntry;
import dsoc.protocol.statemachine.v1.StateSnapshot;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.server.storage.StorageImplUtils;
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.apache.ratis.util.MD5FileUtil;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class SnapshotFileTest {

    @TempDir
    Path dir;

    private static StateSnapshot snapshot(long lastIndex, String value) {
        return StateSnapshot.newBuilder()
                .setLastCommandIndex(lastIndex)
                .addRegisters(RegisterEntry.newBuilder()
                        .setKey("k")
                        .setValue(ByteString.copyFromUtf8(value))
                        .setRevision(lastIndex))
                .build();
    }

    private File file(long term, long index) {
        return dir.resolve(SimpleStateMachineStorage.getSnapshotFileName(term, index)).toFile();
    }

    private List<String> fileNames() throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.map(f -> f.getFileName().toString()).sorted().toList();
        }
    }

    @Test
    void writesAReadableSnapshotWithARatisCompatibleMd5() throws IOException {
        final StateSnapshot contents = snapshot(9, "hello");

        final SnapshotFile.Written written = SnapshotFile.write(file(2, 10), 2, 10, contents);

        assertEquals(contents, SnapshotFile.read(written.file(), 2, 10));
        assertEquals(written.md5(), MD5FileUtil.readStoredMd5ForFile(written.file().toFile()));
        MD5FileUtil.verifySavedMD5(written.file().toFile(), written.md5());
        assertEquals(List.of("snapshot.2_10", "snapshot.2_10.md5"), fileNames());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 7, 8, 12, 20, 28, 33, -1})
    void detectsAFlippedByte(int offset) throws IOException {
        final Path file = SnapshotFile.write(file(1, 5), 1, 5, snapshot(5, "payload")).file();
        final byte[] bytes = Files.readAllBytes(file);
        final int position = offset >= 0 ? offset : bytes.length + offset;
        bytes[position] ^= 0x10;
        Files.write(file, bytes);

        assertThrows(SnapshotFile.CorruptSnapshotException.class, () -> SnapshotFile.read(file, 1, 5));
    }

    @Test
    void detectsTruncation() throws IOException {
        final Path file = SnapshotFile.write(file(1, 5), 1, 5, snapshot(5, "payload")).file();
        final byte[] bytes = Files.readAllBytes(file);
        for (final int length : new int[] {0, 10, SnapshotFile.HEADER_SIZE + 2, bytes.length - 1}) {
            Files.write(file, Arrays.copyOf(bytes, length));
            assertThrows(SnapshotFile.CorruptSnapshotException.class, () -> SnapshotFile.read(file, 1, 5));
        }
    }

    @Test
    void rejectsAFileWhoseHeaderDisagreesWithItsName() throws IOException {
        final Path file = SnapshotFile.write(file(1, 5), 1, 5, snapshot(5, "payload")).file();

        assertThrows(SnapshotFile.CorruptSnapshotException.class, () -> SnapshotFile.read(file, 1, 6));
        assertThrows(SnapshotFile.CorruptSnapshotException.class, () -> SnapshotFile.read(file, 2, 5));
    }

    /**
     * Simulates a crash at every step of writing a second snapshot, then asks Ratis's own storage
     * which snapshot it would use. Until the MD5 file is in place, the new snapshot must not be
     * chosen; once it is, it must be complete and readable.
     */
    @ParameterizedTest
    @EnumSource(SnapshotFile.Step.class)
    void crashAtAnyStepLeavesAUsableLatestSnapshot(SnapshotFile.Step crashAfter) throws IOException {
        final Path groupDir = dir.resolve("group");
        final RaftStorage raftStorage = StorageImplUtils.newRaftStorage(
                groupDir.toFile(), SizeInBytes.ZERO, RaftStorage.StartupOption.FORMAT,
                RaftServerConfigKeys.Log.CorruptionPolicy.EXCEPTION);
        raftStorage.initialize();
        try {
            final SimpleStateMachineStorage storage = new SimpleStateMachineStorage();
            storage.init(raftStorage);
            SnapshotFile.write(storage.getSnapshotFile(1, 10), 1, 10, snapshot(10, "old"));

            final IOException crash = assertThrows(IOException.class, () -> SnapshotFile.write(
                    storage.getSnapshotFile(1, 20), 1, 20, snapshot(20, "new"), step -> {
                        if (step == crashAfter) {
                            throw new IOException("simulated crash after " + step);
                        }
                    }));
            assertTrue(crash.getMessage().contains(crashAfter.name()));

            final SingleFileSnapshotInfo latest = storage.loadLatestSnapshot();
            assertNotNull(latest);
            final long expectedIndex = crashAfter == SnapshotFile.Step.MD5_RENAMED ? 20 : 10;
            assertEquals(expectedIndex, latest.getIndex(), "crash after " + crashAfter);
            final StateSnapshot loaded =
                    SnapshotFile.read(latest.getFile().getPath(), latest.getTerm(), latest.getIndex());
            assertEquals(expectedIndex == 20 ? "new" : "old", loaded.getRegisters(0).getValue().toStringUtf8());

            // Startup cleanup removes whatever temporary files the crash left.
            final Path smDir = raftStorage.getStorageDir().getStateMachineDir().toPath();
            SnapshotFile.deleteTemporaryFiles(smDir);
            try (Stream<Path> files = Files.list(smDir)) {
                assertFalse(files.anyMatch(f -> f.toString().endsWith(SnapshotFile.TMP_SUFFIX)));
            }
        } finally {
            raftStorage.close();
        }
    }

    @Test
    void aFirstSnapshotWithoutItsMd5IsStillCompleteAndReadable() throws IOException {
        // Ratis falls back to the newest snapshot without an MD5 if none has one. The data file is
        // only renamed into place after it is fully written and synced, so it is complete.
        assertThrows(IOException.class, () -> SnapshotFile.write(file(3, 30), 3, 30, snapshot(30, "only"), step -> {
            if (step == SnapshotFile.Step.DATA_RENAMED) {
                throw new IOException("simulated crash");
            }
        }));

        assertEquals("only", SnapshotFile.read(file(3, 30).toPath(), 3, 30).getRegisters(0).getValue().toStringUtf8());
        assertEquals(List.of("snapshot.3_30"), fileNames()); // Data in place, no MD5, no temporary file.
    }

    @Test
    void deleteTemporaryFilesRemovesOnlyTemporaryFiles() throws IOException {
        SnapshotFile.write(file(1, 5), 1, 5, snapshot(5, "keep"));
        Files.writeString(dir.resolve("snapshot.1_9.tmp"), "partial");
        Files.writeString(dir.resolve("snapshot.1_9.md5.tmp"), "partial");

        assertEquals(2, SnapshotFile.deleteTemporaryFiles(dir));
        assertEquals(List.of("snapshot.1_5", "snapshot.1_5.md5"), fileNames());
        assertEquals(0, SnapshotFile.deleteTemporaryFiles(dir.resolve("missing")));
    }
}
