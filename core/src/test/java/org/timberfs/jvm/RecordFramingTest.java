package org.timberfs.jvm;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Verifies the exact timberfs-records(5) byte layout, independent of timberfs. */
class RecordFramingTest {

    private static final byte RS = 0x1E;
    private static final byte US = 0x1F;
    private static final byte NUL = 0x00;

    @Test
    void streamStartIsRsKindUsVersionNul() {
        byte[] s = RecordFraming.STREAM_START;
        assertEquals(RS, s[0]);
        assertEquals(NUL, s[s.length - 1]);
        // between RS and the terminating NUL: "stream-start" US "v=1"
        String body = new String(s, 1, s.length - 2, US_ASCII);
        assertEquals(List.of("stream-start", "v=1"), splitUs(body));
    }

    @Test
    void streamStartNamesTheChannel() {
        byte[] s = RecordFraming.streamStart("reject_2-b");
        assertEquals(RS, s[0]);
        assertEquals(NUL, s[s.length - 1]);
        String body = new String(s, 1, s.length - 2, US_ASCII);
        assertEquals(List.of("stream-start", "v=1", "channel=reject_2-b"), splitUs(body));
    }

    @Test
    void streamStartWithoutChannelIsThePlainOne() {
        assertSame(RecordFraming.STREAM_START, RecordFraming.streamStart(null));
    }

    @Test
    void channelNamesTheIntakeRefusesAreRejected() {
        for (String bad : List.of("", "a b", "a=b", "a/b", "kanal-ø", "a\u001Fb")) {
            assertThrows(IllegalArgumentException.class, () -> RecordFraming.streamStart(bad), bad);
            assertThrows(IllegalArgumentException.class,
                    () -> AsyncAppender.builder(new OutputStreamTransport(null)).channel(bad), bad);
        }
    }

    @Test
    void streamEndIsRsKindNul() {
        byte[] s = RecordFraming.STREAM_END;
        assertEquals(RS, s[0]);
        assertEquals(NUL, s[s.length - 1]);
        assertEquals("stream-end", new String(s, 1, s.length - 2, US_ASCII));
    }

    @Test
    void entryLayoutHeaderThenPayloadThenNul() {
        byte[] payload = "hi\n".getBytes(UTF_8);
        byte[] rec = RecordFraming.entry(payload, 123L);

        assertEquals(RS, rec[0]);
        int hdrNul = indexOf(rec, NUL, 0); // terminates the metadata header
        String body = new String(rec, 1, hdrNul - 1, US_ASCII);
        assertEquals(List.of("entry", "len=3", "ts=123", "wf=123", "wl=123"), splitUs(body));

        // payload follows verbatim, then a closing NUL
        byte[] carried = Arrays.copyOfRange(rec, hdrNul + 1, hdrNul + 1 + payload.length);
        assertArrayEquals(payload, carried);
        assertEquals(NUL, rec[rec.length - 1]);
        assertEquals(hdrNul + 1 + payload.length + 1, rec.length);
    }

    @Test
    void lenIsByteCountAndPayloadMayContainAnyByte() {
        // Payload with embedded NUL/RS/US and multi-byte UTF-8: len is authoritative,
        // so the reader never mis-splits on these.
        byte[] payload = new byte[] {'a', NUL, RS, US, (byte) 0xC3, (byte) 0xA6, '\n'}; // 'æ' = C3 A6
        byte[] rec = RecordFraming.entry(payload, 7L);
        int hdrNul = indexOf(rec, NUL, 0);
        String body = new String(rec, 1, hdrNul - 1, US_ASCII);
        assertTrue(splitUs(body).contains("len=" + payload.length), "len must be the byte count");
        byte[] carried = Arrays.copyOfRange(rec, hdrNul + 1, hdrNul + 1 + payload.length);
        assertArrayEquals(payload, carried);
    }

    private static List<String> splitUs(String body) {
        return Arrays.asList(body.split("", -1));
    }

    private static int indexOf(byte[] a, byte b, int from) {
        for (int i = from; i < a.length; i++) {
            if (a[i] == b) {
                return i;
            }
        }
        return -1;
    }
}
