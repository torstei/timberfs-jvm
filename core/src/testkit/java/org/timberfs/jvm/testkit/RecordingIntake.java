package org.timberfs.jvm.testkit;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.Channels;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * A stand-in for {@code timberfs socket-intake}: listens on a unix socket and
 * parses each connection as a timberfs-records(5) stream, so a test can assert
 * on what a writer sent: its channel, its entries, whether it ended cleanly.
 * Routing to stores is the real intake's job and is tested there.
 */
public final class RecordingIntake implements AutoCloseable {

    private static final int RS = 0x1E;
    private static final byte US = 0x1F;

    /** One {@code entry} record. */
    public record Entry(long ts, long wf, long wl, String payload) {
    }

    /** One connection, as parsed so far. */
    public static final class Stream {
        private Map<String, String> start;
        private final List<Entry> entries = new ArrayList<>();
        private boolean ended;
        private boolean closed;
        private boolean dropped;
        private String error;
        private SocketChannel conn;

        /** The {@code stream-start} keys, or null before it has arrived. */
        public synchronized Map<String, String> start() {
            return start;
        }

        /** The {@code channel} key of {@code stream-start}, or null. */
        public synchronized String channel() {
            return start == null ? null : start.get("channel");
        }

        public synchronized List<Entry> entries() {
            return List.copyOf(entries);
        }

        public synchronized List<String> payloads() {
            return entries.stream().map(Entry::payload).toList();
        }

        /** Whether {@code stream-end} arrived. */
        public synchronized boolean ended() {
            return ended;
        }

        /** Whether the connection has closed, from either side. */
        public synchronized boolean closed() {
            return closed;
        }

        /** What was wrong with the bytes, or null if they were a valid stream. */
        public synchronized String error() {
            return error;
        }

        @Override
        public synchronized String toString() {
            return "Stream{start=" + start + ", entries=" + entries + ", ended=" + ended
                    + ", closed=" + closed + ", error=" + error + "}";
        }
    }

    private final Path path;
    private final ServerSocketChannel server;
    private final Thread acceptor;
    private final List<Stream> streams = new ArrayList<>();

    /** Listen on {@code intake.sock} in {@code dir}. */
    public RecordingIntake(Path dir) throws IOException {
        this.path = dir.resolve("intake.sock");
        this.server = ServerSocketChannel.open(StandardProtocolFamily.UNIX);
        server.bind(UnixDomainSocketAddress.of(path));
        this.acceptor = new Thread(this::acceptLoop, "recording-intake");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    public Path path() {
        return path;
    }

    /** Every connection so far, in the order they were accepted. */
    public synchronized List<Stream> streams() {
        return List.copyOf(streams);
    }

    /**
     * Wait until {@code condition} holds for the connections so far.
     *
     * @throws AssertionError with the streams seen, on timeout
     */
    public List<Stream> await(Predicate<List<Stream>> condition, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        synchronized (this) {
            while (!condition.test(List.copyOf(streams))) {
                long left = deadline - System.nanoTime();
                if (left <= 0) {
                    throw new AssertionError("timed out waiting on the intake; got " + streams);
                }
                wait(Math.max(1, left / 1_000_000));
            }
            return List.copyOf(streams);
        }
    }

    /** Wait until {@code n} connections have closed. */
    public List<Stream> awaitClosed(int n, Duration timeout) throws InterruptedException {
        return await(s -> s.stream().filter(Stream::closed).count() >= n, timeout);
    }

    /** Close every open connection from the intake's side, as a lost peer. */
    public void dropConnections() throws IOException {
        for (Stream s : streams()) {
            SocketChannel c;
            synchronized (s) {
                s.dropped = true;
                c = s.conn;
            }
            c.close();
        }
    }

    @Override
    public void close() throws IOException {
        server.close();
        dropConnections();
        Files.deleteIfExists(path);
    }

    private void acceptLoop() {
        while (server.isOpen()) {
            SocketChannel conn;
            try {
                conn = server.accept();
            } catch (IOException e) {
                return;
            }
            Stream s = new Stream();
            s.conn = conn;
            synchronized (this) {
                streams.add(s);
                notifyAll();
            }
            Thread reader = new Thread(() -> read(conn, s), "recording-intake-conn");
            reader.setDaemon(true);
            reader.start();
        }
    }

    private void read(SocketChannel conn, Stream s) {
        String error = null;
        try (InputStream in = Channels.newInputStream(conn)) {
            int b;
            while ((b = in.read()) != -1) {
                if (b != RS) {
                    throw new IOException("expected RS at a record start, got 0x" + Integer.toHexString(b));
                }
                List<String> fields = splitHeader(readUntilNul(in));
                String kind = fields.get(0);
                Map<String, String> keys = keys(fields);
                synchronized (s) {
                    if (s.start == null && !kind.equals("stream-start")) {
                        throw new IOException("first record is " + kind + ", not stream-start");
                    }
                }
                switch (kind) {
                    case "stream-start" -> {
                        synchronized (s) {
                            if (s.start != null) {
                                throw new IOException("a second stream-start");
                            }
                            s.start = keys;
                        }
                    }
                    case "entry" -> {
                        int len = Integer.parseInt(keys.get("len"));
                        byte[] payload = in.readNBytes(len);
                        if (payload.length < len || in.read() != 0) {
                            throw new IOException("entry not followed by its " + len + " bytes and a NUL");
                        }
                        Entry e = new Entry(Long.parseLong(keys.get("ts")), Long.parseLong(keys.get("wf")),
                                Long.parseLong(keys.get("wl")), new String(payload, UTF_8));
                        synchronized (s) {
                            s.entries.add(e);
                        }
                    }
                    case "stream-end" -> {
                        synchronized (s) {
                            s.ended = true;
                        }
                    }
                    default -> {
                        // unknown kinds are ignored, as the real reader does
                    }
                }
                synchronized (this) {
                    notifyAll();
                }
            }
        } catch (IOException | RuntimeException e) {
            error = e.toString();
        } finally {
            synchronized (s) {
                if (!s.dropped) {
                    s.error = error;
                }
                s.closed = true;
            }
            synchronized (this) {
                notifyAll();
            }
        }
    }

    private static byte[] readUntilNul(InputStream in) throws IOException {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        int c;
        while ((c = in.read()) != 0) {
            if (c == -1) {
                throw new EOFException("header not terminated by NUL");
            }
            b.write(c);
        }
        return b.toByteArray();
    }

    private static List<String> splitHeader(byte[] header) {
        List<String> out = new ArrayList<>();
        int from = 0;
        for (int i = 0; i <= header.length; i++) {
            if (i == header.length || header[i] == US) {
                out.add(new String(header, from, i - from, US_ASCII));
                from = i + 1;
            }
        }
        return out;
    }

    private static Map<String, String> keys(List<String> fields) throws IOException {
        Map<String, String> keys = new LinkedHashMap<>();
        for (String f : fields.subList(1, fields.size())) {
            int eq = f.indexOf('=');
            if (eq < 1) {
                throw new IOException("field is not key=value: " + f);
            }
            keys.put(f.substring(0, eq), f.substring(eq + 1));
        }
        return keys;
    }
}
