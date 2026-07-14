package org.timberfs.jvm;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * End-to-end against the real {@code timberfs} binary (skipped if it is not on
 * PATH): frame records with the core, feed them through
 * {@code timberfs append --records}, and read them back with {@code timberfs
 * query}. This is what pins the wire format to the actual consumer.
 */
class TimberfsAppendIntegrationTest {

    @Test
    void roundTripThroughRealTimberfs(@TempDir Path tmp) throws Exception {
        assumeTrue(timberfsAvailable(), "timberfs binary not on PATH");

        Path store = tmp.resolve("app.log"); // -> app.log.trunk / app.log.rings in tmp

        AsyncAppender appender = AsyncAppender.builder(
                        SubprocessTransport.appendRecords(store.toString()))
                .installShutdownHook(false)
                .build();

        long ts = 1_752_000_000_000L; // fixed epoch ms (2025-07-08T…Z)
        for (int i = 1; i <= 3; i++) {
            String line = "2025-07-08 12:00:0" + i + ".000 [main] INFO Demo - hello " + i + "\n";
            appender.append(line.getBytes(UTF_8), ts + i);
        }
        appender.close(); // drains queue, emits stream-end, closes stdin -> timberfs flushes & exits

        String out = run(tmp, "timberfs", "query", store.toString());
        assertTrue(out.contains("hello 1"), () -> "query output missing 'hello 1':\n" + out);
        assertTrue(out.contains("hello 2"), () -> "query output missing 'hello 2':\n" + out);
        assertTrue(out.contains("hello 3"), () -> "query output missing 'hello 3':\n" + out);
        assertEquals(0L, appender.dropped(), "no records should have been dropped");
    }

    @Test
    void multilineStackTraceStaysOneEntry(@TempDir Path tmp) throws Exception {
        assumeTrue(timberfsAvailable(), "timberfs binary not on PATH");

        Path store = tmp.resolve("app.log");
        AsyncAppender appender = AsyncAppender.builder(
                        SubprocessTransport.appendRecords(store.toString()))
                .installShutdownHook(false)
                .build();

        // One log event whose payload spans several lines (a stack trace). Because
        // it is a single len-framed record, it lands as one entry regardless of the
        // embedded newlines.
        String event = "2025-07-08 12:00:00.000 [main] ERROR Demo - boom\n"
                + "java.lang.RuntimeException: boom\n"
                + "\tat Demo.main(Demo.java:1)\n"
                + "\tat Demo.run(Demo.java:2)\n";
        appender.append(event.getBytes(UTF_8), 1_752_000_000_000L);
        appender.close();

        String out = run(tmp, "timberfs", "query", store.toString());
        assertTrue(out.contains("java.lang.RuntimeException: boom"), out);
        assertTrue(out.contains("\tat Demo.main(Demo.java:1)"), out);
    }

    static boolean timberfsAvailable() {
        try {
            Process p = new ProcessBuilder("timberfs", "--version")
                    .redirectErrorStream(true).start();
            p.getInputStream().readAllBytes();
            return p.waitFor(10, SECONDS) && p.exitValue() == 0;
        } catch (Exception e) {
            return false;
        }
    }

    static String run(Path cwd, String... cmd) throws Exception {
        Process p = new ProcessBuilder(cmd).directory(cwd.toFile())
                .redirectErrorStream(true).start();
        byte[] bytes = p.getInputStream().readAllBytes();
        p.waitFor(30, SECONDS);
        return new String(bytes, UTF_8);
    }
}
