package dd.reporters

import java.io.Writer

import scala.util.Try

import dd.interfaces.{CompResult, Document, Reporter}

/**
 * Reporter that writes JSON comparison results to the process console.
 *
 * The JSON serialization and eligibility rules are delegated to
 * `JsonReporter`. Output is flushed after every accepted result and closing
 * this reporter does not close the process standard output stream.
 *
 * @param minTrue minimum number of similar comparator results required
 */
class ConsoleReporter(minTrue: Int = 0) extends Reporter:
  private val delegate: JsonReporter = new JsonReporter(
    new ConsoleWriter,
    minTrue,
    flushResults = true,
    prettyPrint = true
  )

  /**
   * Writes the pair as pretty-printed JSON to standard output when it has at
   * least {@code minTrue} similar results.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param otherFields extra fields of both documents written with the results
   * @param results comparator results of the pair
   * @return failure when the pair cannot be serialized or written
   */
  override def writeResults(originalDoc: Document,
                            currentDoc: Document,
                            otherFields: Seq[String],
                            results: Seq[CompResult]): Try[Unit] =
    delegate.writeResults(originalDoc, currentDoc, otherFields, results)

  /**
   * Closes the JSON array and flushes the console without closing stdout.
   * @return failure when the output cannot be written
   */
  override def close(): Try[Unit] = delegate.close()

  /** Writer adapter that keeps the process standard output open. */
  private final class ConsoleWriter extends Writer:
    /**
     * Writes a character buffer to standard output.
     *
     * @param cbuf character buffer
     * @param off first character offset
     * @param len number of characters to write
     */
    override def write(cbuf: Array[Char], off: Int, len: Int): Unit =
      System.out.print(String(cbuf, off, len))

    /** Flushes standard output. */
    override def flush(): Unit = System.out.flush()

    /** Flushes standard output without closing the process stream. */
    override def close(): Unit = flush()
