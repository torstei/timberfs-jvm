package org.timberfs.jvm;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Spawns {@code timberfs append --records} as a child process and writes the
 * record stream to its stdin — the self-contained model that needs no systemd
 * wiring, so it drops into any deployment (containers, tests, laptops) as long
 * as the {@code timberfs} binary is on {@code PATH}.
 *
 * <p>The writer owns the child's lifecycle: {@link #reopen()} (re)spawns it,
 * {@link #close()} closes stdin so timberfs sees EOF and flushes, then waits
 * briefly before destroying. Its stdout/stderr are inherited, so timberfs's own
 * progress/retention notes surface in this process's console (which, under
 * systemd, is the journal). {@link AsyncAppender} handles restart/backoff.
 *
 * <p>Trade-off vs {@link FifoTransport}: a subprocess is per-JVM and does not
 * survive a JVM restart, and a respawn of a streaming appender is at-least-once
 * (a crash mid-flush may duplicate a little). Prefer the supervised FIFO where
 * lifecycles should be decoupled.
 */
public final class SubprocessTransport implements Transport {

    private final List<String> command;
    private final long shutdownWaitMs;

    private Process process;
    private OutputStream current;

    public SubprocessTransport(List<String> command) {
        this(command, 5000);
    }

    public SubprocessTransport(List<String> command, long shutdownWaitMs) {
        this.command = List.copyOf(command);
        this.shutdownWaitMs = shutdownWaitMs;
    }

    /**
     * Convenience: {@code timberfs append --records --into <dest> [extraArgs...]}.
     * Pass e.g. {@code "--retain", "30d"} as extra args.
     */
    public static SubprocessTransport appendRecords(String dest, String... extraArgs) {
        List<String> cmd = new ArrayList<>();
        cmd.add("timberfs");
        cmd.add("append");
        cmd.add("--records");
        cmd.add("--into");
        cmd.add(dest);
        cmd.addAll(Arrays.asList(extraArgs));
        return new SubprocessTransport(cmd);
    }

    @Override
    public void reopen() throws IOException {
        close();
        ProcessBuilder pb = new ProcessBuilder(command)
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT);
        process = pb.start();
        current = new BufferedOutputStream(process.getOutputStream());
    }

    @Override
    public OutputStream out() {
        if (current == null) {
            throw new IllegalStateException("SubprocessTransport not started");
        }
        return current;
    }

    @Override
    public void close() {
        OutputStream c = current;
        current = null;
        if (c != null) {
            try {
                c.close(); // EOF on the child's stdin -> timberfs flushes and exits
            } catch (IOException ignore) {
                // broken pipe on a dead child; nothing to do.
            }
        }
        Process p = process;
        process = null;
        if (p != null) {
            try {
                if (!p.waitFor(shutdownWaitMs, TimeUnit.MILLISECONDS)) {
                    p.destroy();
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                p.destroy();
            }
        }
    }
}
