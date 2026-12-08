package org.timberfs.jvm.scribe

import org.timberfs.jvm.{AsyncAppender, CountingFallback, FallbackSink, FifoTransport, SubprocessTransport, UnixSocketTransport}
import scribe.LogRecord
import scribe.output.LogOutput
import scribe.output.format.OutputFormat
import scribe.writer.Writer

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Path

/**
 * A scribe `Writer` that emits the timberfs-records(5) stream — the same shape
 * as scribe's own `FileWriter`/`ConsoleWriter`, so it drops into a `LogHandler`
 * anywhere those do.
 *
 * The Writer is deliberately thin: it renders the already-formatted `LogOutput`
 * to plain text (no ANSI — the payload is stored text that `timberfs query`
 * re-emits), keeps the trailing newline so the reconstructed trunk is normal
 * newline-delimited text, and hands the bytes plus `record.timeStamp` (the
 * event's own epoch-ms, used as ts/wf/wl) to the framework-agnostic
 * [[org.timberfs.jvm.AsyncAppender]]. All the real work — framing, transport,
 * backpressure and fallback — lives in `timberfs-jvm-core`.
 *
 * Construct one with the factories on the companion, or wire an [[AsyncAppender]]
 * directly for full control.
 */
class TimberfsWriter(appender: AsyncAppender) extends Writer {

  override def write(record: LogRecord, output: LogOutput, outputFormat: OutputFormat): Unit = {
    val text = output.plainText
    val payload = if (text.endsWith("\n")) text else text + "\n"
    appender.append(payload.getBytes(UTF_8), record.timeStamp)
  }

  /** Flush the queue, emit stream-end, and close the transport. */
  override def dispose(): Unit = appender.close()
}

object TimberfsWriter {

  /**
   * Supervised FIFO: write to a FIFO that a systemd-managed
   * `timberfs append --records` drains (see the `timberfs-log@` units). Robust
   * across consumer restarts. Uses the default counting fallback.
   */
  def fifo(path: Path): TimberfsWriter =
    new TimberfsWriter(AsyncAppender.builder(new FifoTransport(path)).build())

  def fifo(path: Path, fallback: FallbackSink): TimberfsWriter =
    new TimberfsWriter(AsyncAppender.builder(new FifoTransport(path)).fallback(fallback).build())

  /**
   * Self-contained: spawn `timberfs append --records --into dest [extraArgs...]`
   * as a child process (no systemd wiring). Pass e.g. `"--retain", "30d"`.
   */
  def subprocess(dest: String, extraArgs: String*): TimberfsWriter =
    new TimberfsWriter(
      AsyncAppender.builder(SubprocessTransport.appendRecords(dest, extraArgs: _*)).build()
    )

  def subprocess(dest: String, fallback: FallbackSink, extraArgs: String*): TimberfsWriter =
    new TimberfsWriter(
      AsyncAppender.builder(SubprocessTransport.appendRecords(dest, extraArgs: _*))
        .fallback(fallback)
        .build()
    )

  /**
   * Socket intake: connect to `timberfs socket-intake` at
   * `/run/timberfs/intake.sock`. The store is the one the running unit's grant
   * names, so the JVM must run as a systemd unit with a grant.
   */
  def socket(): TimberfsWriter = socket(UnixSocketTransport.DEFAULT_PATH, None, new CountingFallback())

  /**
   * Socket intake, writing `channel`: a section of the unit's grant, so one
   * service can log to several stores. Give each logger that needs its own
   * store its own writer: a writer is one connection, with one channel.
   */
  def socket(channel: String): TimberfsWriter =
    socket(UnixSocketTransport.DEFAULT_PATH, Some(channel), new CountingFallback())

  def socket(channel: String, fallback: FallbackSink): TimberfsWriter =
    socket(UnixSocketTransport.DEFAULT_PATH, Some(channel), fallback)

  def socket(path: Path, channel: Option[String], fallback: FallbackSink): TimberfsWriter =
    new TimberfsWriter(
      AsyncAppender.builder(new UnixSocketTransport(path))
        .channel(channel.orNull)
        .fallback(fallback)
        .build()
    )
}
