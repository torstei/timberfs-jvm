package org.timberfs.jvm.scribe

import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Test
import scribe.format.Formatter
import scribe.{Level, Logger}

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.concurrent.TimeUnit.SECONDS
import scala.jdk.StreamConverters._

/**
 * End-to-end: configure a real scribe logger to write everything to timberfs
 * through [[TimberfsWriter]], then read it back with `timberfs query`. This is
 * the exact shape a downstream logging setup uses — construct a writer, add it
 * as a handler — so it doubles as a proof that wiring timberfs into any scribe
 * configuration is trivial.
 *
 * Skipped when the `timberfs` binary is not on PATH (a JUnit assumption, so it
 * reports as skipped, never failed). Lives in the shared scribe test source, so
 * it runs under both Scala 2.13 and Scala 3.
 */
class ScribeEndToEndTest {

  @Test
  def scribeLogsFlowThroughToATimberfsStore(): Unit = {
    assumeTrue(timberfsAvailable(), "timberfs binary not on PATH")

    val tmp = Files.createTempDirectory("timberfs-scribe-e2e")
    val store = tmp.resolve("app.log")
    try {
      // Exactly what an application's logger config would do: a handler whose
      // writer is a TimberfsWriter. Subprocess transport = zero infra (it spawns
      // `timberfs append --records`); swap in TimberfsWriter.fifo(...) for the
      // supervised model.
      val writer = TimberfsWriter.subprocess(store.toString)
      val log = Logger("timberfs-e2e")
        .orphan()
        .clearHandlers()
        .withHandler(writer = writer, minimumLevel = Some(Level.Info), formatter = Formatter.simple)
        .replace()

      log.info("e2e alpha")
      log.warn("e2e bravo")
      log.info("e2e charlie req-8f3a")
      log.info("multi\nline\nmessage") // embedded newlines stay one len-framed entry
      log.debug("filtered out below the handler's minimum level")

      writer.dispose() // flush + stream-end, and the subprocess drains and exits

      val out = query(tmp, store)
      assertTrue(out.contains("e2e alpha"), out)
      assertTrue(out.contains("e2e bravo"), out)
      assertTrue(out.contains("req-8f3a"), out)
      assertTrue(out.contains("multi") && out.contains("line") && out.contains("message"), out)
      assertTrue(!out.contains("filtered out"), "below-minimum level should not appear:\n" + out)
    } finally {
      deleteRecursively(tmp)
    }
  }

  private def timberfsAvailable(): Boolean =
    try {
      val p = new ProcessBuilder("timberfs", "--version").redirectErrorStream(true).start()
      p.getInputStream.readAllBytes()
      p.waitFor(10, SECONDS) && p.exitValue() == 0
    } catch {
      case _: Exception => false
    }

  private def query(cwd: Path, store: Path): String = {
    val p = new ProcessBuilder("timberfs", "query", store.toString)
      .directory(cwd.toFile)
      .redirectErrorStream(true)
      .start()
    val bytes = p.getInputStream.readAllBytes()
    p.waitFor(30, SECONDS)
    new String(bytes, UTF_8)
  }

  private def deleteRecursively(dir: Path): Unit =
    Files.walk(dir).toScala(List).reverse.foreach(p => Files.deleteIfExists(p))
}
