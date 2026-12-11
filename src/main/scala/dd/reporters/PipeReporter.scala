package dd.reporters

import java.io.Writer

import scala.util.Try

import dd.interfaces.{CompResult, Document, Reporter, SimilarityStatus}
import org.apache.commons.csv.CSVFormat

/**
 * Reporter that serializes comparison results as delimited text output.
 *
 * The reporter optionally emits a header row, filters matches according to the
 * minimum number of successful comparator results, and writes the selected
 * fields plus comparison metadata into a pipe-separated stream.
 *
 * Each row has, for every extra field, its value in the source and in the
 * candidate, followed by eight columns per comparator result (comparator,
 * field, both raw values, both compared values, similarity, status). Values
 * are trimmed. Not thread safe.
 *
 * @param writer destination; closed by {@link close}
 * @param recordSeparator text written between rows (no separator after the last)
 * @param putHeader true to write a header row before the first row
 * @param minTrue minimum number of {@code yes} results for a pair to be written
 * @param flushResults true to flush the writer after every row
 */
class PipeReporter(writer: Writer,
                   recordSeparator: String,
                   putHeader: Boolean,
                   minTrue: Int,
                   flushResults: Boolean = false) extends Reporter:
  private val fieldSeparator: String = "|"
  private val formatBuilder: CSVFormat.Builder = CSVFormat.Builder.create().setRecordSeparator(recordSeparator).setTrim(true)
    .setDelimiter(fieldSeparator).setAutoFlush(true)
  private val format: CSVFormat = formatBuilder.get()
  private var headerWritten: Boolean = !putHeader
  private var lineWritten: Boolean = false

  /**
   * Writes the header on the first call (even when this pair is skipped) and
   * then the pair's row when it has at least {@code minTrue} similar results.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param otherFields extra fields of both documents written before the results
   * @param results comparator results of the pair; must not be empty
   * @return failure for empty results or a write error
   */
  override def writeResults(originalDoc: Document,
                            currentDoc: Document,
                            otherFields: Seq[String],
                            results: Seq[CompResult]): Try[Unit] = {
    for
      _ <- requireNonEmpty(results)
      _ <- ensureHeader(otherFields, results)
      _ <- writeRowIfEligible(originalDoc, currentDoc, otherFields, results)
    yield ()
  }

  /**
   * Closes the writer, which flushes the pending rows.
   * @return failure when the writer cannot be closed
   */
  override def close(): Try[Unit] = Try(writer.close())

  /**
   * Writes the header row: "<field>_1" and "<field>_2" for every extra field,
   * then the eight result column names once per comparator result.
   *
   * @param format CSV format used to serialize the output
   * @param otherFields extra field names
   * @param results results of the first pair, used to count the comparators
   * @return failure when the writer fails
   */
  private def writeHeader(format: CSVFormat,
                          otherFields: Seq[String],
                          results: Seq[CompResult]): Try[Unit] =
    val header = otherFields.flatMap(fld => Seq(s"${fld.trim}_1", s"${fld.trim}_2")) ++
      results.flatMap(_ => Seq("Comparator", "Field", "originalField", "currentField", "originalFieldOther",
        "currentFieldOther", "Similarity", "isSimilar"))

    Try:
      writer.write(format.format(header*))
      lineWritten = true
      flushIfRequested()

  /**
   * Returns the extra field values of both documents, alternating source and
   * candidate for each field.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param otherFields extra field names
   * @return two values per field; repeated values are joined with "|"
   */
  private def getOtherFields(originalDoc: Document,
                             currentDoc: Document,
                             otherFields: Seq[String]): Seq[String] =
    /**
     * Collects and joins all values for a requested field.
     *
     * @param doc document that provides the field values
     * @param oField field name to collect
     * @return joined field value, or the empty string when absent
     */
    def collectField(doc: Document,
                     oField: String): String =
      doc.fields.filter(_._1.equals(oField)).map(_._2).mkString(fieldSeparator)

    otherFields.flatMap:
      oField => Seq(collectField(originalDoc, oField), collectField(currentDoc, oField))

  /**
   * Validates that a pair has comparator results.
   *
   * @param results comparator results of the current pair
   * @return failure with "Empty results sequence" when there is none
   */
  private def requireNonEmpty(results: Seq[CompResult]): Try[Unit] =
    Try:
      require(results.nonEmpty, "Empty results sequence")

  /**
   * Writes the header if requested and not written yet.
   *
   * @param otherFields extra field names
   * @param results comparator results of the current pair
   * @return failure when the header cannot be written
   */
  private def ensureHeader(otherFields: Seq[String],
                           results: Seq[CompResult]): Try[Unit] =
    if headerWritten then Try(())
    else
      writeHeader(format, otherFields, results).map(_ => headerWritten = true)

  /**
   * Writes the current row, preceded by the record separator when another
   * line was already written, if it has at least {@code minTrue} {@code yes}
   * results.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param otherFields extra field names
   * @param results comparator results of the current pair
   * @return success when written or skipped; failure when the writer fails
   */
  private def writeRowIfEligible(originalDoc: Document,
                                 currentDoc: Document,
                                 otherFields: Seq[String],
                                 results: Seq[CompResult]): Try[Unit] = {
    // if results.count(_.isSimilar == SimilarityStatus.yes) >= minTrue then println(s"isSimilar count=${results.count(_.isSimilar == SimilarityStatus.yes)} min=$minTrue")
    if results.count(_.isSimilar == SimilarityStatus.yes) < minTrue then Try(())
    else
      val serialized: Seq[String] = serializeRow(originalDoc, currentDoc, otherFields, results)
      Try:
        if lineWritten then writer.write(recordSeparator)
        writer.write(format.format(serialized*))
        lineWritten = true
        flushIfRequested()
  }

  /** Flushes the writer when immediate output was requested. */
  private def flushIfRequested(): Unit =
    if flushResults then writer.flush()

  /**
   * Serializes the current pair into the row columns.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param otherFields extra field names
   * @param results comparator results of the current pair
   * @return extra field values followed by eight values per result
   */
  private def serializeRow(originalDoc: Document,
                           currentDoc: Document,
                           otherFields: Seq[String],
                           results: Seq[CompResult]): Seq[String] =
    val otherFieldValues = getOtherFields(originalDoc, currentDoc, otherFields)
    otherFieldValues ++ results.flatMap(getResultFields)

  /**
   * Returns the eight columns of a comparator result.
   *
   * @param result comparison result to serialize
   * @return name, field, original and current raw values, original and
   *         current compared values (empty when absent), similarity and status
   */
  private def getResultFields(result: CompResult): Seq[String] =
    Seq(result.name, result.fieldName,
      result.originalField,
      result.currentField,
      result.originalFieldOther.getOrElse(""),
      result.currentFieldOther.getOrElse(""),
      result.similarity.toString, ReporterSimilarityStatus.displayValue(result))
