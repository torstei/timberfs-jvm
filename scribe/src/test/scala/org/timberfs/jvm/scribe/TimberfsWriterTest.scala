package org.timberfs.jvm.scribe

import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.api.Test
import org.timberfs.jvm.{AsyncAppender, OutputStreamTransport}
import scribe.format.Formatter
import scribe.{Level, Logger}

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets.UTF_8

/**
 * Drives a real scribe logger through the writer into an in-memory stream and
 * checks the timberfs-records(5) framing appears around the message. (The
 * end-to-end round-trip against the real timberfs binary lives in the core
 * module's integration test.)
 */
class TimberfsWriterTest {

  @Test
  def logsAreFramedAsRecords(): Unit = {
    val captured = new ByteArrayOutputStream()
    val appender = AsyncAppender
      .builder(new OutputStreamTransport(captured))
      .installShutdownHook(false)
      .build()
    val writer = new TimberfsWriter(appender)

    val logger = Logger("timberfs-writer-test")
      .orphan()
      .clearHandlers()
      .withHandler(writer = writer, minimumLevel = Some(Level.Info), formatter = Formatter.simple)
      .replace()

    logger.info("hello timberfs")
    writer.dispose() // flush queue + stream-end

    val bytes = captured.toByteArray
    assertTrue(bytes.length > 0, "nothing was written")
    assertEquals(0x1e.toByte, bytes(0), "stream must start with an RS-marked record")

    val text = new String(bytes, UTF_8)
    assertTrue(text.contains("stream-start"), text)
    assertTrue(text.contains("entry"), text)
    assertTrue(text.contains("hello timberfs"), text)
    assertTrue(text.contains("stream-end"), text)
    assertEquals(0L, appender.dropped())
  }
}
