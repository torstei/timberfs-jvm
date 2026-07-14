package org.timberfs.jvm;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;

/**
 * Writes the record stream to a FIFO that a supervised {@code timberfs append
 * --records} consumes — the flagship production model. Pair it with the
 * {@code timberfs-log@.socket}/{@code .service} templates (see {@code contrib/}):
 * systemd creates the FIFO and holds it open {@code O_RDWR}, so the consumer
 * service can crash, upgrade or restart without the writer ever seeing EOF or
 * EPIPE — bytes buffer in the kernel pipe and drain when it returns.
 *
 * <p>By default this transport also opens the FIFO {@code O_RDWR} (via
 * {@link RandomAccessFile} in {@code "rw"} mode) rather than write-only. That
 * keeps it robust even without the systemd socket holding a reader: opening
 * never blocks waiting for a reader, and a consumer that goes away mid-stream
 * never turns a write into EPIPE — it just backs up against the pipe buffer.
 * (Set {@code writeOnly} to force plain {@code O_WRONLY} when you know a reader
 * is always present.)
 *
 * <p>Guarded against the footgun of a mistyped path: {@code "rw"} would create
 * a regular file, so {@link #reopen()} refuses anything that exists and is not
 * a FIFO, and refuses a missing path — the FIFO must be pre-created (by the
 * socket unit, or {@code mkfifo}).
 */
public final class FifoTransport implements Transport {

    private final Path path;
    private final boolean writeOnly;

    private OutputStream current;

    public FifoTransport(Path path) {
        this(path, false);
    }

    public FifoTransport(Path path, boolean writeOnly) {
        this.path = path;
        this.writeOnly = writeOnly;
    }

    @Override
    public void reopen() throws IOException {
        close();
        if (!Files.exists(path)) {
            throw new IOException("FIFO does not exist (create it with the timberfs-log socket unit "
                    + "or mkfifo): " + path);
        }
        BasicFileAttributes a = Files.readAttributes(path, BasicFileAttributes.class);
        if (a.isRegularFile() || a.isDirectory() || a.isSymbolicLink()) {
            throw new IOException("refusing to write: not a FIFO: " + path);
        }
        if (writeOnly) {
            current = new BufferedOutputStream(Files.newOutputStream(path));
        } else {
            // O_RDWR: never blocks on open, never EPIPEs when the consumer flaps.
            // The channel owns the fd; closing the stream closes it (no double close).
            RandomAccessFile raf = new RandomAccessFile(path.toFile(), "rw");
            current = new BufferedOutputStream(Channels.newOutputStream(raf.getChannel()));
        }
    }

    @Override
    public OutputStream out() {
        if (current == null) {
            throw new IllegalStateException("FifoTransport not open");
        }
        return current;
    }

    @Override
    public void close() {
        OutputStream c = current;
        current = null;
        if (c != null) {
            try {
                c.close();
            } catch (IOException ignore) {
                // closing a broken FIFO can throw; nothing useful to do.
            }
        }
    }
}
