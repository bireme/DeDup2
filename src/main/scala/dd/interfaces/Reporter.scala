package dd.interfaces

import scala.util.Try

/**
 * Contract for output reporters in the deduplication pipeline.
 *
 * Reporters receive each document pair together with the comparison results and
 * are responsible for persisting, serializing, or exporting the resulting
 * information to the chosen destination.
 */
trait Reporter:
  /**
   * Records one compared pair. Implementations may skip pairs that do not
   * reach their minimum number of similar fields.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param otherFields extra document fields copied to the output beside the results
   * @param results comparator results of the pair
   * @return failure when the destination cannot be written
   */
  def writeResults(originalDoc: Document,
                   currentDoc: Document,
                   otherFields: Seq[String],
                   results: Seq[CompResult]): Try[Unit]

  /**
   * Flushes pending output and releases the destination (file, index,
   * database connection).
   * @return failure when the destination cannot be flushed or closed
   */
  def close(): Try[Unit]
