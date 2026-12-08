package org.timberfs.jvm;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.Channels;
import java.nio.channels.SocketChannel;
import java.nio.file.Path;

/**
 * Writes the record stream to the unix socket of {@code timberfs socket-intake}
 * ({@code timberfs-socket.socket}). The intake knows the writer by the systemd
 * unit that connects, and writes the store the unit's grant names, so the JVM
 * must run as a unit that has a grant under {@code /etc/timberfs/socket.d/unit/}.
 *
 * <p>A grant with sections offers channels: name one with
 * {@link AsyncAppender.Builder#channel(String)}, and the stream goes to that
 * section's store. Each appender holds its own connection.
 *
 * <p>The socket unit holds the listening socket and the intake keeps accepted
 * connections across its own restarts, so a restart of the intake does not
 * break the connection. If the connection does break, the appender reconnects
 * with backoff and sends {@code stream-start} again.
 */
public final class UnixSocketTransport implements Transport {

    /** Where {@code timberfs-socket.socket} listens. */
    public static final Path DEFAULT_PATH = Path.of("/run/timberfs/intake.sock");

    private final Path path;

    private OutputStream current;

    public UnixSocketTransport() {
        this(DEFAULT_PATH);
    }

    public UnixSocketTransport(Path path) {
        this.path = path;
    }

    @Override
    public void reopen() throws IOException {
        close();
        SocketChannel ch = SocketChannel.open(StandardProtocolFamily.UNIX);
        try {
            ch.connect(UnixDomainSocketAddress.of(path));
        } catch (IOException e) {
            ch.close();
            throw new IOException("cannot connect to the timberfs socket intake at " + path
                    + ": " + e.getMessage(), e);
        }
        // The stream owns the channel: closing it closes the socket.
        current = new BufferedOutputStream(Channels.newOutputStream(ch));
    }

    @Override
    public OutputStream out() {
        if (current == null) {
            throw new IllegalStateException("UnixSocketTransport not open");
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
                // the peer is gone; nothing useful to do.
            }
        }
    }
}
