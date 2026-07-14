package org.timberfs.jvm;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FifoTransportTest {

    @Test
    void refusesToWriteARegularFile(@TempDir Path tmp) throws Exception {
        // The O_RDWR ("rw") open would otherwise CREATE a regular file and
        // silently swallow logs; reopen() must refuse a non-FIFO instead.
        Path regular = tmp.resolve("not-a-fifo");
        Files.writeString(regular, "x");

        FifoTransport t = new FifoTransport(regular);
        IOException e = assertThrows(IOException.class, t::reopen);
        assertTrue(e.getMessage().toLowerCase().contains("fifo"), e.getMessage());
    }

    @Test
    void refusesAMissingPath(@TempDir Path tmp) {
        FifoTransport t = new FifoTransport(tmp.resolve("does-not-exist.pipe"));
        assertThrows(IOException.class, t::reopen);
    }
}
