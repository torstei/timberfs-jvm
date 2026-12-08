package org.timberfs.jvm;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

/**
 * Encoder for the timberfs-records(5) wire format — the stream consumed by
 * {@code timberfs append --records} and {@code timberfs import --records}.
 *
 * <p>A stream is a sequence of NUL-terminated records. A record is a metadata
 * header — a leading RS byte ({@code 0x1E}), then US-separated ({@code 0x1F})
 * {@code key=value} fields, the first of which is the record kind — followed,
 * for {@code entry} records, by exactly {@code len} verbatim payload bytes and
 * a closing NUL (a resync marker; the payload is read by its authoritative
 * {@code len}, so it may contain any byte including NUL, RS or US).
 *
 * <pre>
 *   RS "stream-start" US "v=1" [US "channel=NAME"]                NUL
 *   RS "entry" US "len=N" US "ts=T" US "wf=T" US "wl=T"           NUL  &lt;N payload bytes&gt;  NUL
 *   RS "stream-end"                                               NUL
 * </pre>
 *
 * <p><b>Why we set wf/wl, not just ts.</b> In the {@code append --records}
 * ingest path timberfs stamps the write-time index (.rings) with the entry's
 * write window {@code wf/wl} when present, and otherwise with "now" — the
 * entry's own {@code ts} is <i>not</i> consulted there. Because a logger knows
 * the exact event time, we set {@code ts = wf = wl = eventEpochMillis}: the
 * index then reflects the true event time rather than the moment the sink
 * happened to process the byte, independent of sink lag or of re-parsing our
 * formatted text. ({@code import --records} does derive from {@code ts}, so we
 * emit it too — the same stream feeds either verb.)
 *
 * <p>Unknown kinds and keys are ignored by the reader, so the format grows
 * additively. This class is pure and stateless; framing has no I/O.
 */
public final class RecordFraming {

    private RecordFraming() {
    }

    /** Record separator: marks the start of every metadata header. */
    static final byte RS = 0x1E;
    /** Unit separator: between {@code key=value} fields within a header. */
    static final byte US = 0x1F;
    /** NUL: terminates a header, and follows an entry payload as a resync marker. */
    static final byte NUL = 0x00;

    /** Wire version this encoder speaks; must match the sink ({@code v=1}). */
    public static final int VERSION = 1;

    private static final Pattern CHANNEL = Pattern.compile("[A-Za-z0-9_-]+");

    /** {@code stream-start} record. Emit once, before any entry. */
    public static final byte[] STREAM_START = header("stream-start", "v=" + VERSION);

    /**
     * {@code stream-start} naming a channel: which of the connecting unit's
     * stores {@code timberfs socket-intake} writes, one section of the unit's
     * grant. Other readers ignore the key.
     *
     * @param channel letters, digits, {@code -} and {@code _}; {@code null}
     *                gives the plain {@link #STREAM_START}
     * @throws IllegalArgumentException if the name has any other character
     */
    public static byte[] streamStart(String channel) {
        if (channel == null) {
            return STREAM_START;
        }
        return header("stream-start", "v=" + VERSION, "channel=" + requireValidChannel(channel));
    }

    /** Returns {@code channel} if the socket intake would accept it as a channel name. */
    public static String requireValidChannel(String channel) {
        if (channel == null || !CHANNEL.matcher(channel).matches()) {
            throw new IllegalArgumentException(
                    "channel names are letters, digits, '-' and '_': " + channel);
        }
        return channel;
    }

    /**
     * {@code stream-end} record. Emit once, on clean shutdown: its arrival is
     * the completeness marker, and its absence is what makes the sink report a
     * truncated stream via its exit code.
     */
    public static final byte[] STREAM_END = header("stream-end");

    /**
     * Encode one {@code entry} record: header + verbatim payload + closing NUL.
     *
     * @param payload  the entry bytes, stored verbatim. Keep the trailing
     *                 {@code '\n'} so the reconstructed trunk is normal
     *                 newline-delimited text that {@code query} can re-split.
     * @param tsMillis the event time (epoch ms); becomes {@code ts}, {@code wf}
     *                 and {@code wl}.
     * @return the framed record, ready to write to a {@link Transport}.
     */
    public static byte[] entry(byte[] payload, long tsMillis) {
        byte[] h = header("entry",
                "len=" + payload.length,
                "ts=" + tsMillis,
                "wf=" + tsMillis,
                "wl=" + tsMillis);
        byte[] out = new byte[h.length + payload.length + 1];
        System.arraycopy(h, 0, out, 0, h.length);
        System.arraycopy(payload, 0, out, h.length, payload.length);
        out[out.length - 1] = NUL; // closing resync NUL after the payload
        return out;
    }

    /**
     * Build a metadata header: {@code RS kind (US field)* NUL}. Kind and fields
     * are ASCII; the terminating NUL is included.
     */
    private static byte[] header(String kind, String... fields) {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        b.write(RS);
        ascii(b, kind);
        for (String f : fields) {
            b.write(US);
            ascii(b, f);
        }
        b.write(NUL);
        return b.toByteArray();
    }

    private static void ascii(ByteArrayOutputStream b, String s) {
        byte[] bytes = s.getBytes(StandardCharsets.US_ASCII);
        b.write(bytes, 0, bytes.length);
    }
}
