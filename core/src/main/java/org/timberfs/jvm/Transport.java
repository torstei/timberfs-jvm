package org.timberfs.jvm;

import java.io.IOException;
import java.io.OutputStream;

/**
 * Where the framed record bytes go, and how the connection recovers — the one
 * axis on which the delivery models (supervised FIFO, spawned subprocess, a
 * fixed stream) actually differ. {@link RecordFraming} produces the bytes; a
 * {@code Transport} is only responsible for carrying them and re-establishing
 * itself after a failure.
 *
 * <p>Lifecycle, as driven by {@link AsyncAppender}'s single drain thread (so
 * implementations need not be thread-safe): {@link #reopen()} is called before
 * the first write and again after any {@link IOException}; {@link #out()}
 * returns the current stream between successful reopens; {@link #close()} is
 * called once at shutdown.
 */
public interface Transport {

    /**
     * The current output stream. Only valid after a successful {@link #reopen()}.
     *
     * @throws IllegalStateException if called before the transport is open.
     */
    OutputStream out();

    /**
     * (Re)establish the output stream, closing any previous one first. Throwing
     * here signals "still unavailable" — the appender backs off and retries,
     * diverting records to the fallback meanwhile.
     */
    void reopen() throws IOException;

    /** Flush and release the stream and any underlying resources. Idempotent. */
    void close();
}
