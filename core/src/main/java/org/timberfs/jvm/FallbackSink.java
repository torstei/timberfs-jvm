package org.timberfs.jvm;

import java.nio.file.Path;

/**
 * Where a log record goes when it cannot reach timberfs — because the bounded
 * queue is full or the transport is down. This is the "never wedge the app,
 * never silently vanish" boundary: application threads never block on the pipe,
 * and overflow is diverted here rather than dropped into the void.
 *
 * <p>Called from both application threads (queue-full) and the drain thread
 * (transport down), so implementations <b>must be thread-safe</b>.
 *
 * <p>The argument is the <i>plain payload</i> (the formatted log line), not the
 * framed record — so a file fallback is human-readable and directly re-ingestable
 * with {@code timberfs import}.
 */
public interface FallbackSink {

    /**
     * @param payload      the formatted log line (as handed to
     *                     {@link AsyncAppender#append}), including its trailing
     *                     newline.
     * @param droppedTotal running count of records diverted here since start.
     */
    void spill(byte[] payload, long droppedTotal);

    /** Count and periodically warn on {@code System.err}; discards payloads. */
    static FallbackSink counting() {
        return new CountingFallback();
    }

    /**
     * Append payloads to a flat file — lossless, and importable later with
     * {@code timberfs import <file> --into <store>} (idempotent, deduping).
     */
    static FallbackSink file(Path path) {
        return new FileFallback(path);
    }
}
