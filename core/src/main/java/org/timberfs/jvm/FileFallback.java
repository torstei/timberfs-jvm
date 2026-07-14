package org.timberfs.jvm;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * A lossless fallback: append the plain payloads to a flat spill file. When
 * timberfs is reachable again, fold the spill back into the same store with
 * {@code timberfs import <spillfile> --into <store>} — idempotent and
 * line-deduping, so nothing is lost, it just took the slow path home.
 *
 * <p>Best-effort by nature (it is the last line of defence): if even the spill
 * file cannot be written, it counts and warns on {@code System.err} rather than
 * throwing back into the logging path.
 */
public final class FileFallback implements FallbackSink {

    private final Path path;
    private final Object lock = new Object();

    private OutputStream out;
    private long fileErrors;

    public FileFallback(Path path) {
        this.path = path;
    }

    @Override
    public void spill(byte[] payload, long droppedTotal) {
        synchronized (lock) {
            try {
                if (out == null) {
                    out = new BufferedOutputStream(Files.newOutputStream(path,
                            StandardOpenOption.CREATE, StandardOpenOption.APPEND));
                }
                out.write(payload);
                out.flush();
            } catch (IOException e) {
                if (fileErrors++ == 0) {
                    System.err.println("timberfs-jvm: fallback spill file " + path
                            + " is not writable (" + e.getMessage() + "); records are being lost");
                }
            }
        }
    }

    /** Flush and close the spill file (e.g. on shutdown). */
    public void close() {
        synchronized (lock) {
            OutputStream o = out;
            out = null;
            if (o != null) {
                try {
                    o.close();
                } catch (IOException ignore) {
                    // best effort
                }
            }
        }
    }
}
