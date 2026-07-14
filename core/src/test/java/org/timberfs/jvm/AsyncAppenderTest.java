package org.timberfs.jvm;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Deterministic, timberfs-free tests for the boundary this repo owns: the
 * bounded queue, the drain thread, reconnection, and the fallback policy.
 */
class AsyncAppenderTest {

    // ---- helpers ---------------------------------------------------------

    /** Captures dropped payloads; called from producer and drain threads. */
    static final class CapturingFallback implements FallbackSink {
        final List<String> dropped = Collections.synchronizedList(new ArrayList<>());

        @Override
        public void spill(byte[] payload, long droppedTotal) {
            dropped.add(new String(payload, UTF_8));
        }
    }

    /**
     * Writes framed bytes to an in-memory buffer. Can be told to fail the first
     * {@code failReopens} reopen() calls, or to throw on any write whose bytes
     * contain {@code failWriteMarker} (content-based → order-independent).
     */
    static final class ScriptedTransport implements Transport {
        final ByteArrayOutputStream sink = new ByteArrayOutputStream();
        final AtomicInteger reopenCount = new AtomicInteger();
        volatile int failReopens = 0;
        volatile String failWriteMarker = null;

        private final OutputStream out = new OutputStream() {
            @Override
            public void write(int b) {
                sink.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                if (failWriteMarker != null
                        && new String(b, off, len, UTF_8).contains(failWriteMarker)) {
                    throw new IOException("scripted write failure");
                }
                sink.write(b, off, len);
            }
        };

        @Override
        public void reopen() throws IOException {
            if (reopenCount.getAndIncrement() < failReopens) {
                throw new IOException("scripted reopen failure");
            }
        }

        @Override
        public OutputStream out() {
            return out;
        }

        @Override
        public void close() {
        }

        byte[] bytes() {
            return sink.toByteArray();
        }
    }

    /** Blocks every write until {@link #release()}, so the queue backs up. */
    static final class BlockingTransport implements Transport {
        final ByteArrayOutputStream sink = new ByteArrayOutputStream();
        private final CountDownLatch gate = new CountDownLatch(1);

        private final OutputStream out = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                await();
                sink.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                await();
                sink.write(b, off, len);
            }

            private void await() throws IOException {
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
        };

        void release() {
            gate.countDown();
        }

        @Override
        public void reopen() {
        }

        @Override
        public OutputStream out() {
            return out;
        }

        @Override
        public void close() {
        }

        byte[] bytes() {
            return sink.toByteArray();
        }
    }

    /** The RS "entry" US header prefix — one per delivered entry record. */
    private static byte[] entryHeader() {
        byte[] e = "entry".getBytes(US_ASCII);
        byte[] m = new byte[e.length + 2];
        m[0] = 0x1E;
        System.arraycopy(e, 0, m, 1, e.length);
        m[e.length + 1] = 0x1F;
        return m;
    }

    private static int count(byte[] hay, byte[] needle) {
        int n = 0;
        outer:
        for (int i = 0; i + needle.length <= hay.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (hay[i + j] != needle[j]) {
                    continue outer;
                }
            }
            n++;
        }
        return n;
    }

    private static void appendLine(AsyncAppender a, String s, long ts) {
        a.append((s + "\n").getBytes(UTF_8), ts);
    }

    // ---- tests -----------------------------------------------------------

    @Test
    void happyPath_streamStartEntriesStreamEnd() {
        ScriptedTransport t = new ScriptedTransport();
        CapturingFallback fb = new CapturingFallback();
        AsyncAppender a = AsyncAppender.builder(t).fallback(fb).installShutdownHook(false).build();

        appendLine(a, "one", 100);
        appendLine(a, "two", 200);
        a.close();

        byte[] out = t.bytes();
        assertEquals(1, count(out, RecordFraming.STREAM_START), "one stream-start");
        assertEquals(2, count(out, entryHeader()), "two entries");
        assertEquals(1, count(out, RecordFraming.STREAM_END), "stream-end on close");
        String s = new String(out, UTF_8);
        assertTrue(s.contains("one") && s.contains("two"));
        assertEquals(0, a.dropped());
        assertTrue(fb.dropped.isEmpty());
    }

    @Test
    void transportDown_everythingSpillsToFallback() {
        ScriptedTransport t = new ScriptedTransport();
        t.failReopens = Integer.MAX_VALUE; // never opens
        CapturingFallback fb = new CapturingFallback();
        AsyncAppender a = AsyncAppender.builder(t).fallback(fb).backoff(0, 0)
                .installShutdownHook(false).build();

        int total = 20;
        for (int i = 0; i < total; i++) {
            appendLine(a, "m" + i, i);
        }
        a.close();

        assertEquals(total, a.dropped(), "all records diverted");
        assertEquals(total, fb.dropped.size());
        assertEquals(0, count(t.bytes(), entryHeader()), "nothing delivered");
    }

    @Test
    void reconnect_reEmitsStreamStartAndKeepsGoing() {
        ScriptedTransport t = new ScriptedTransport();
        t.failWriteMarker = "BOOM"; // the record whose write blows up
        CapturingFallback fb = new CapturingFallback();
        AsyncAppender a = AsyncAppender.builder(t).fallback(fb).backoff(0, 0)
                .installShutdownHook(false).build();

        appendLine(a, "ok-1", 1);
        appendLine(a, "BOOM-2", 2);
        appendLine(a, "ok-3", 3);
        a.close();

        byte[] out = t.bytes();
        assertEquals(2, count(out, RecordFraming.STREAM_START),
                "stream-start re-emitted after the reconnect");
        String s = new String(out, UTF_8);
        assertTrue(s.contains("ok-1") && s.contains("ok-3"), "records around the failure delivered");
        assertFalse(s.contains("BOOM"), "the failed record is not in the delivered stream");
        assertEquals(1, fb.dropped.size());
        assertTrue(fb.dropped.get(0).contains("BOOM"), "failed record went to the fallback");
    }

    @Test
    void queueFull_overflowsToFallback_withoutBlockingTheCaller() {
        BlockingTransport t = new BlockingTransport();
        CapturingFallback fb = new CapturingFallback();
        AsyncAppender a = AsyncAppender.builder(t).fallback(fb).queueCapacity(2)
                .installShutdownHook(false).build();

        int total = 50;
        long startNs = System.nanoTime();
        for (int i = 0; i < total; i++) {
            appendLine(a, "|m" + i + "|", i);
        }
        long elapsedMs = (System.nanoTime() - startNs) / 1_000_000;

        // The transport is wedged, yet the calling thread sailed through.
        assertTrue(elapsedMs < 2000, "append() blocked for " + elapsedMs + "ms");
        assertTrue(a.dropped() > 0, "expected overflow to the fallback");

        t.release();
        a.close();

        int delivered = count(t.bytes(), entryHeader());
        assertEquals(total, delivered + fb.dropped.size(), "no records lost (delivered + dropped)");
    }

    @Test
    void concurrentAppends_loseNothing() throws Exception {
        ScriptedTransport t = new ScriptedTransport();
        CapturingFallback fb = new CapturingFallback();
        AsyncAppender a = AsyncAppender.builder(t).fallback(fb).queueCapacity(8192)
                .installShutdownHook(false).build();

        int threads = 6;
        int per = 300;
        int total = threads * per;
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> workers = new ArrayList<>();
        for (int th = 0; th < threads; th++) {
            int id = th;
            Thread w = new Thread(() -> {
                try {
                    go.await();
                } catch (InterruptedException e) {
                    return;
                }
                for (int i = 0; i < per; i++) {
                    appendLine(a, "|t" + id + "-" + i + "|", i);
                }
            });
            workers.add(w);
            w.start();
        }
        go.countDown();
        for (Thread w : workers) {
            w.join();
        }
        a.close();

        int delivered = count(t.bytes(), entryHeader());
        assertEquals(total, delivered + fb.dropped.size(), "delivered + dropped accounts for every record");
        assertEquals(total, delivered, "queue was large enough that nothing overflowed");
        // spot-check that specific records actually made it through the framing
        String s = new String(t.bytes(), UTF_8);
        assertTrue(s.contains("|t0-0|"));
        assertTrue(s.contains("|t5-299|"));
        assertTrue(s.contains("|t3-150|"));
    }
}
