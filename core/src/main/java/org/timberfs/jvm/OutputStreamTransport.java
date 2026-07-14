package org.timberfs.jvm;

import java.io.IOException;
import java.io.OutputStream;

/**
 * Writes the record stream to a caller-supplied {@link OutputStream} — for
 * piping to {@code timberfs append --records} via {@code System.out}, or for
 * tests. A fixed stream cannot be re-established, so this transport can open
 * exactly once: a later {@link #reopen()} throws, and {@link AsyncAppender}
 * then diverts records to the fallback (a broken fixed stream is unrecoverable
 * by definition).
 *
 * <p>{@link #close()} flushes but does not close the supplied stream by default
 * (you rarely want to close {@code System.out}); pass {@code closeUnderlying}
 * to change that.
 */
public final class OutputStreamTransport implements Transport {

    private final OutputStream os;
    private final boolean closeUnderlying;
    private boolean opened;

    public OutputStreamTransport(OutputStream os) {
        this(os, false);
    }

    public OutputStreamTransport(OutputStream os, boolean closeUnderlying) {
        this.os = os;
        this.closeUnderlying = closeUnderlying;
    }

    @Override
    public void reopen() throws IOException {
        if (opened) {
            throw new IOException("OutputStreamTransport cannot reopen a fixed stream");
        }
        opened = true;
    }

    @Override
    public OutputStream out() {
        return os;
    }

    @Override
    public void close() {
        try {
            os.flush();
        } catch (IOException ignore) {
            // best effort
        }
        if (closeUnderlying) {
            try {
                os.close();
            } catch (IOException ignore) {
                // best effort
            }
        }
    }
}
