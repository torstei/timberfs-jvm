package org.timberfs.jvm;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileFallbackTest {

    @Test
    void appendsPayloadsVerbatim(@TempDir Path tmp) throws Exception {
        Path spill = tmp.resolve("spill.log");
        FileFallback fb = new FileFallback(spill);

        fb.spill("alpha\n".getBytes(UTF_8), 1);
        fb.spill("beta\n".getBytes(UTF_8), 2);
        fb.close();

        // The spill is exactly the payloads, so `timberfs import` can fold it back.
        assertEquals("alpha\nbeta\n", Files.readString(spill));
    }

    @Test
    void createsThenAppendsAcrossSpills(@TempDir Path tmp) throws Exception {
        Path spill = tmp.resolve("nested/spill.log");
        Files.createDirectories(spill.getParent());
        FileFallback fb = new FileFallback(spill);
        for (int i = 0; i < 3; i++) {
            fb.spill(("line" + i + "\n").getBytes(UTF_8), i + 1);
        }
        fb.close();

        assertEquals("line0\nline1\nline2\n", Files.readString(spill));
    }
}
