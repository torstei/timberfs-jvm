package org.timberfs.jvm.scribe

import org.junit.jupiter.api.Assertions.{assertEquals, assertNull, assertTrue}
import org.junit.jupiter.api.Test
import org.timberfs.jvm.{AsyncAppender, CountingFallback, OutputStreamTransport}
import scribe.format.Formatter
import scribe.{Level, Logger}

import java.io.ByteArrayOutputStream
import org.timberfs.jvm.testkit.RecordingIntake

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.Duration
import scala.jdk.CollectionConverters._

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

  @Test
  def socketWritersEachWriteTheirChannel(): Unit = {
    val dir = Files.createTempDirectory("timberfs-writer-test")
    val intake = new RecordingIntake(dir)
    try {
      val main = TimberfsWriter.socket(intake.path(), None, new CountingFallback())
      val reject = TimberfsWriter.socket(intake.path(), Some("reject"), new CountingFallback())

      def logger(name: String, writer: TimberfsWriter): Logger =
        Logger(name)
          .orphan()
          .clearHandlers()
          .withHandler(writer = writer, minimumLevel = Some(Level.Info), formatter = Formatter.simple)
          .replace()

      logger("timberfs-writer-main", main).info("delivered")
      logger("timberfs-writer-reject", reject).info("rejected mail")
      main.dispose()
      reject.dispose()

      val streams = intake.awaitClosed(2, Duration.ofSeconds(10)).asScala
      val byChannel = streams.map(s => Option(s.channel()) -> s).toMap
      assertEquals(Set(None, Some("reject")), byChannel.keySet)
      streams.foreach { s =>
        assertNull(s.error(), s.toString)
        assertTrue(s.ended(), s.toString)
      }
      def lines(channel: Option[String]) = byChannel(channel).payloads().asScala.toList
      assertEquals(1, lines(None).size, lines(None).toString)
      assertTrue(lines(None).head.endsWith("delivered\n"), lines(None).toString)
      assertEquals(1, lines(Some("reject")).size, lines(Some("reject")).toString)
      assertTrue(lines(Some("reject")).head.endsWith("rejected mail\n"), lines(Some("reject")).toString)
    } finally {
      intake.close()
      Files.delete(dir)
    }
  }
}
