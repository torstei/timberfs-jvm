package org.timberfs.jvm;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.timberfs.jvm.testkit.RecordingIntake;
import org.timberfs.jvm.testkit.RecordingIntake.Entry;
import org.timberfs.jvm.testkit.RecordingIntake.Stream;

class UnixSocketTransportTest {

    private static final Duration WAIT = Duration.ofSeconds(10);

    @Test
    void refusesWhenNothingListens(@TempDir Path tmp) {
        UnixSocketTransport t = new UnixSocketTransport(tmp.resolve("intake.sock"));
        assertThrows(IOException.class, t::reopen);
    }

    @Test
    void streamOpensWithItsChannelAndEnds(@TempDir Path tmp) throws Exception {
        try (RecordingIntake intake = new RecordingIntake(tmp)) {
            AsyncAppender appender = appender(intake, "reject");
            appender.append("hello\n".getBytes(UTF_8), 42L);
            appender.close();

            Stream s = intake.awaitClosed(1, WAIT).get(0);
            assertNull(s.error(), s.toString());
            assertEquals(Map.of("v", "1", "channel", "reject"), s.start());
            assertEquals(List.of(new Entry(42L, 42L, 42L, "hello\n")), s.entries());
            assertTrue(s.ended(), s.toString());
            assertEquals(0, appender.dropped());
        }
    }

    @Test
    void withoutAChannelTheStreamNamesNone(@TempDir Path tmp) throws Exception {
        try (RecordingIntake intake = new RecordingIntake(tmp)) {
            AsyncAppender appender = appender(intake, null);
            appender.append("main\n".getBytes(UTF_8), 1L);
            appender.close();

            Stream s = intake.awaitClosed(1, WAIT).get(0);
            assertNull(s.error(), s.toString());
            assertEquals(Map.of("v", "1"), s.start());
            assertEquals(List.of("main\n"), s.payloads());
        }
    }

    @Test
    void eachAppenderIsItsOwnConnectionWithItsOwnChannel(@TempDir Path tmp) throws Exception {
        try (RecordingIntake intake = new RecordingIntake(tmp)) {
            AsyncAppender main = appender(intake, null);
            AsyncAppender reject = appender(intake, "reject");
            AsyncAppender panic = appender(intake, "panic");
            for (int i = 0; i < 50; i++) {
                main.append(("main " + i + "\n").getBytes(UTF_8), i);
                reject.append(("reject " + i + "\n").getBytes(UTF_8), i);
                panic.append(("panic " + i + "\n").getBytes(UTF_8), i);
            }
            main.close();
            reject.close();
            panic.close();

            List<Stream> streams = intake.awaitClosed(3, WAIT);
            assertEquals(3, streams.size(), streams.toString());
            Map<String, Stream> byChannel = streams.stream()
                    .collect(Collectors.toMap(s -> String.valueOf(s.channel()), s -> s));
            assertEquals(Set.of("null", "reject", "panic"), byChannel.keySet());
            byChannel.forEach((channel, s) -> {
                assertNull(s.error(), s.toString());
                assertTrue(s.ended(), s.toString());
                String prefix = channel.equals("null") ? "main" : channel;
                assertEquals(50, s.entries().size(), s.toString());
                assertTrue(s.payloads().stream().allMatch(p -> p.startsWith(prefix + " ")), s.toString());
            });
        }
    }

    @Test
    void aReconnectNamesTheChannelAgain(@TempDir Path tmp) throws Exception {
        try (RecordingIntake intake = new RecordingIntake(tmp)) {
            AsyncAppender appender = appender(intake, "reject");
            appender.append("first\n".getBytes(UTF_8), 1L);
            intake.await(s -> s.size() == 1 && s.get(0).entries().size() == 1, WAIT);
            intake.dropConnections();

            // A write to the dropped peer fails at some point; keep logging
            // until the appender has reconnected and delivered.
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (intake.streams().size() < 2 || intake.streams().get(1).entries().isEmpty()) {
                assertTrue(System.nanoTime() < deadline, "no reconnect: " + intake.streams());
                appender.append("again\n".getBytes(UTF_8), 2L);
                Thread.sleep(10);
            }
            appender.close();

            Stream second = intake.awaitClosed(2, WAIT).get(1);
            assertNull(second.error(), second.toString());
            assertEquals("reject", second.channel());
            assertTrue(second.ended(), second.toString());
        }
    }

    private static AsyncAppender appender(RecordingIntake intake, String channel) {
        return AsyncAppender.builder(new UnixSocketTransport(intake.path()))
                .channel(channel)
                .backoff(5, 20)
                .flushIntervalMs(10)
                .installShutdownHook(false)
                .build();
    }
}
