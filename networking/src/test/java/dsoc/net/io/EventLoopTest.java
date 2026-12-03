package dsoc.net.io;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.core.logging.Logger;
import dsoc.net.testing.LoopThread;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Pipe;
import java.nio.channels.SelectionKey;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class EventLoopTest {

    private static Pipe openPipe() throws IOException {
        final Pipe pipe = Pipe.open();
        pipe.source().configureBlocking(false);
        return pipe;
    }

    private static void writeByte(Pipe pipe) throws IOException {
        pipe.sink().write(ByteBuffer.wrap(new byte[] {'x'}));
    }

    @Test
    void timersFireInDeadlineOrder() throws IOException {
        try (EventLoop loop = new EventLoop(Logger.disabled())) {
            final List<Integer> order = new ArrayList<>();
            loop.runAfter(Duration.ofMillis(30), () -> order.add(3));
            loop.runAfter(Duration.ofMillis(10), () -> order.add(1));
            loop.runAfter(Duration.ofMillis(20), () -> order.add(2));
            loop.runAfter(Duration.ofMillis(40), loop::stop);
            loop.run();
            assertEquals(List.of(1, 2, 3), order);
        }
    }

    @Test
    void timerDoesNotFireEarly() throws IOException {
        try (EventLoop loop = new EventLoop(Logger.disabled())) {
            final long start = System.nanoTime();
            final long[] fired = new long[1];
            loop.runAfter(Duration.ofMillis(25), () -> {
                fired[0] = System.nanoTime();
                loop.stop();
            });
            loop.run();
            assertTrue(fired[0] - start >= Duration.ofMillis(25).toNanos());
        }
    }

    @Test
    void cancelledTimerDoesNotFire() throws IOException {
        try (EventLoop loop = new EventLoop(Logger.disabled())) {
            final AtomicBoolean fired = new AtomicBoolean();
            loop.runAfter(Duration.ofMillis(10), () -> fired.set(true)).cancel();
            loop.runAfter(Duration.ofMillis(30), loop::stop);
            loop.run();
            assertFalse(fired.get());
        }
    }

    @Test
    void timerCanCancelAnotherDueTimer() throws IOException {
        try (EventLoop loop = new EventLoop(Logger.disabled())) {
            final AtomicBoolean secondFired = new AtomicBoolean();
            final EventLoop.Timer[] second = new EventLoop.Timer[1];
            loop.runAfter(Duration.ofMillis(5), () -> second[0].cancel());
            second[0] = loop.runAfter(Duration.ofMillis(5), () -> secondFired.set(true));
            loop.runAfter(Duration.ofMillis(30), loop::stop);
            loop.run();
            assertFalse(secondFired.get());
        }
    }

    @Test
    void zeroDelayTimerReschedulingItselfDoesNotStarveIo() throws IOException {
        try (EventLoop loop = new EventLoop(Logger.disabled())) {
            final Pipe pipe = openPipe();
            final AtomicBoolean ioSeen = new AtomicBoolean();
            loop.watch(pipe.source(), SelectionKey.OP_READ, ops -> {
                ioSeen.set(true);
                loop.stop();
            });
            final Runnable[] spin = new Runnable[1];
            spin[0] = () -> loop.runAfter(Duration.ZERO, spin[0]);
            loop.runAfter(Duration.ZERO, spin[0]);
            writeByte(pipe);
            loop.run();
            assertTrue(ioSeen.get());
        }
    }

    @Test
    void postFromAnotherThreadRunsOnLoopThread() throws InterruptedException {
        try (LoopThread loop = new LoopThread()) {
            final AtomicBoolean ranOnLoop = new AtomicBoolean();
            final Thread poster = Thread.ofPlatform().start(
                    () -> loop.loop().post(() -> ranOnLoop.set(loop.loop().inLoopThread())));
            poster.join();
            assertTrue(loop.eventually(ranOnLoop::get));
        }
    }

    @Test
    void postedTasksRunInOrder() {
        try (LoopThread loop = new LoopThread()) {
            final List<Integer> order = new ArrayList<>(); // Loop thread only.
            for (int i = 0; i < 100; i++) {
                final int value = i;
                loop.loop().post(() -> order.add(value));
            }
            final List<Integer> result = loop.call(() -> List.copyOf(order));
            assertEquals(100, result.size());
            for (int i = 0; i < 100; i++) {
                assertEquals(i, result.get(i));
            }
        }
    }

    @Test
    void stopFromAnotherThreadReturnsFromRun() throws Exception {
        try (EventLoop loop = new EventLoop(Logger.disabled())) {
            final Thread stopper = Thread.ofPlatform().start(() -> {
                try {
                    Thread.sleep(20);
                } catch (InterruptedException ignored) {
                    // Stop anyway.
                }
                loop.stop();
            });
            loop.run(); // Must return.
            stopper.join();
        }
    }

    @Test
    void runMayOnlyBeCalledOnce() throws IOException {
        try (EventLoop loop = new EventLoop(Logger.disabled())) {
            loop.stop();
            loop.run();
            assertThrows(IllegalStateException.class, loop::run);
        }
    }

    @Test
    void dispatchesReadableChannel() throws IOException {
        try (EventLoop loop = new EventLoop(Logger.disabled())) {
            final Pipe pipe = openPipe();
            final int[] calls = new int[1];
            loop.watch(pipe.source(), SelectionKey.OP_READ, ops -> {
                assertTrue((ops & SelectionKey.OP_READ) != 0);
                calls[0]++;
                try {
                    pipe.source().read(ByteBuffer.allocate(1));
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                loop.stop();
            });
            writeByte(pipe);
            loop.run();
            assertEquals(1, calls[0]);
        }
    }

    @Test
    void callbackMayCancelAnotherReadyWatch() throws IOException {
        try (EventLoop loop = new EventLoop(Logger.disabled())) {
            final Pipe a = openPipe();
            final Pipe b = openPipe();
            final int[] calls = new int[1];
            final EventLoop.Watch[] watches = new EventLoop.Watch[2];
            // Whichever runs first cancels both; both are ready in the same iteration.
            final EventLoop.IoHandler handler = ops -> {
                calls[0]++;
                watches[0].cancel();
                watches[1].cancel();
            };
            watches[0] = loop.watch(a.source(), SelectionKey.OP_READ, handler);
            watches[1] = loop.watch(b.source(), SelectionKey.OP_READ, handler);
            writeByte(a);
            writeByte(b);
            loop.runAfter(Duration.ofMillis(30), loop::stop);
            loop.run();
            assertEquals(1, calls[0]);
        }
    }

    @Test
    void loopOnlyMethodsRejectOtherThreads() {
        try (LoopThread loop = new LoopThread()) {
            loop.call(() -> true); // Ensure run() has started.
            assertThrows(IllegalStateException.class, () -> loop.loop().runAfter(Duration.ZERO, () -> {}));
        }
    }
}
