package org.timberfs.jvm;

import java.io.IOException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The async, back-pressure-safe boundary between application threads and a
 * {@link Transport}. Framing lives in {@link RecordFraming}; this class owns the
 * queue, the single drain thread, reconnection, and the fallback policy.
 *
 * <pre>
 *   app threads --&gt; append() --&gt; [bounded queue] --&gt; drain thread --&gt; Transport
 *                       |  queue full / transport down
 *                       +--------------------------------------------&gt; FallbackSink
 * </pre>
 *
 * <p><b>Application threads never block on the pipe.</b> {@link #append} does a
 * non-blocking {@code offer}; if the queue is full it diverts to the
 * {@link FallbackSink} and returns immediately. The single drain thread does the
 * blocking writes, so a stalled or restarting consumer can only ever fill the
 * queue (then overflow to the fallback) — it can never wedge a request thread.
 *
 * <p><b>Reconnection.</b> The drain thread frames each entry and writes it,
 * re-emitting {@code stream-start} after any reconnect. On an {@link IOException}
 * it marks the transport unhealthy, spills the in-flight record, and retries
 * {@link Transport#reopen()} with exponential backoff — diverting records to the
 * fallback until the transport comes back. A clean {@link #close()} drains what
 * is queued, emits {@code stream-end}, and closes the transport.
 */
public final class AsyncAppender implements AutoCloseable {

    private static final class Entry {
        final byte[] payload;
        final long ts;

        Entry(byte[] payload, long ts) {
            this.payload = payload;
            this.ts = ts;
        }
    }

    /**
     * Queued by {@link #close()} to wake the drain thread. Interrupting it
     * instead would close an interruptible channel mid-write.
     */
    private static final Entry WAKE = new Entry(null, 0);

    private final Transport transport;
    private final byte[] streamStart;
    private final FallbackSink fallback;
    private final BlockingQueue<Entry> queue;
    private final long flushIntervalMs;
    private final long initialBackoffMs;
    private final long maxBackoffMs;

    private final Thread drainThread;
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private volatile boolean running = true;

    private Thread shutdownHook;

    // Drain-thread-only state (no synchronization needed — single thread).
    private boolean started;
    private boolean healthy;
    private long nextReopenAt;
    private long backoff;

    private AsyncAppender(Builder b) {
        this.transport = b.transport;
        this.streamStart = RecordFraming.streamStart(b.channel);
        this.fallback = b.fallback;
        this.queue = new ArrayBlockingQueue<>(b.queueCapacity);
        this.flushIntervalMs = b.flushIntervalMs;
        this.initialBackoffMs = b.initialBackoffMs;
        this.maxBackoffMs = b.maxBackoffMs;
        this.backoff = b.initialBackoffMs;

        this.drainThread = new Thread(this::drainLoop, b.threadName);
        this.drainThread.setDaemon(true);
        this.drainThread.start();

        if (b.installShutdownHook) {
            shutdownHook = new Thread(this::closeQuietly, b.threadName + "-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdownHook);
        }
    }

    public static Builder builder(Transport transport) {
        return new Builder(transport);
    }

    /**
     * Enqueue one formatted log line for delivery. Non-blocking: on a full queue
     * the record is diverted to the fallback. Keep the trailing newline on
     * {@code payload}.
     *
     * @param payload  the formatted line bytes (verbatim entry payload)
     * @param tsMillis the event time (epoch ms) -&gt; ts/wf/wl
     */
    public void append(byte[] payload, long tsMillis) {
        if (closed.get() || !queue.offer(new Entry(payload, tsMillis))) {
            fallback.spill(payload, dropped.incrementAndGet());
        }
    }

    /** Records diverted to the fallback since start. */
    public long dropped() {
        return dropped.get();
    }

    private void drainLoop() {
        while (running || !queue.isEmpty()) {
            Entry e;
            try {
                e = queue.poll(flushIntervalMs, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ie) {
                continue;
            }
            if (e == WAKE) {
                continue;
            }
            if (e == null) {
                // Idle tick: try to recover while there is nothing to write.
                if (!healthy) {
                    tryReopen();
                }
                continue;
            }
            deliver(e);
        }
        // Shutdown: mark the stream complete if we still have a healthy transport.
        if (healthy) {
            try {
                transport.out().write(RecordFraming.STREAM_END);
                transport.out().flush();
            } catch (IOException ignore) {
                // consumer already gone; the data that mattered is already there.
            }
        }
        transport.close();
    }

    private void deliver(Entry e) {
        if (!healthy && !tryReopen()) {
            fallback.spill(e.payload, dropped.incrementAndGet());
            return;
        }
        try {
            if (!started) {
                transport.out().write(streamStart);
                started = true;
            }
            transport.out().write(RecordFraming.entry(e.payload, e.ts));
            transport.out().flush();
        } catch (IOException io) {
            // Lost the connection mid-write: this record goes to the fallback,
            // and the next attempt will reopen (with backoff).
            healthy = false;
            started = false;
            fallback.spill(e.payload, dropped.incrementAndGet());
        }
    }

    /**
     * Attempt to (re)establish the transport, honouring exponential backoff.
     * Returns true iff the transport is healthy afterwards.
     */
    private boolean tryReopen() {
        if (healthy) {
            return true;
        }
        long now = System.currentTimeMillis();
        if (now < nextReopenAt) {
            return false;
        }
        try {
            transport.reopen();
            healthy = true;
            started = false; // re-emit stream-start on the fresh connection
            backoff = initialBackoffMs;
            return true;
        } catch (IOException io) {
            nextReopenAt = now + backoff;
            backoff = Math.min(maxBackoffMs, backoff * 2);
            return false;
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return; // idempotent: dispose() + shutdown hook must not double-run
        }
        running = false;
        queue.offer(WAKE); // a full queue keeps the drain thread busy anyway
        try {
            drainThread.join(TimeUnit.SECONDS.toMillis(10));
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
        if (shutdownHook != null) {
            try {
                Runtime.getRuntime().removeShutdownHook(shutdownHook);
            } catch (IllegalStateException ignore) {
                // already shutting down — the hook is running us; fine.
            }
        }
    }

    private void closeQuietly() {
        try {
            close();
        } catch (RuntimeException ignore) {
            // shutdown-hook path: never propagate.
        }
    }

    /** Fluent construction with sensible defaults. */
    public static final class Builder {
        private final Transport transport;
        private String channel;
        private FallbackSink fallback = new CountingFallback();
        private int queueCapacity = 8192;
        private long flushIntervalMs = 1000;
        private long initialBackoffMs = 200;
        private long maxBackoffMs = 5000;
        private boolean installShutdownHook = true;
        private String threadName = "timberfs-appender";

        private Builder(Transport transport) {
            this.transport = transport;
        }

        /**
         * Name a channel in {@code stream-start}, re-sent on every reconnect.
         * {@code timberfs socket-intake} writes the stream to that section of
         * the unit's grant; other readers ignore it. One appender is one
         * connection, so it has one channel: use an appender per channel.
         *
         * @param channel letters, digits, {@code -} and {@code _}, or
         *                {@code null} for the grant's default store
         */
        public Builder channel(String channel) {
            this.channel = channel == null ? null : RecordFraming.requireValidChannel(channel);
            return this;
        }

        public Builder fallback(FallbackSink fallback) {
            this.fallback = fallback;
            return this;
        }

        /** Max records buffered before overflow diverts to the fallback. */
        public Builder queueCapacity(int queueCapacity) {
            this.queueCapacity = queueCapacity;
            return this;
        }

        /** How often the idle drain thread wakes to flush / retry a reopen. */
        public Builder flushIntervalMs(long flushIntervalMs) {
            this.flushIntervalMs = flushIntervalMs;
            return this;
        }

        public Builder backoff(long initialMs, long maxMs) {
            this.initialBackoffMs = initialMs;
            this.maxBackoffMs = maxMs;
            return this;
        }

        public Builder installShutdownHook(boolean installShutdownHook) {
            this.installShutdownHook = installShutdownHook;
            return this;
        }

        public Builder threadName(String threadName) {
            this.threadName = threadName;
            return this;
        }

        public AsyncAppender build() {
            return new AsyncAppender(this);
        }
    }
}
