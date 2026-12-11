package dd.reporters

import java.io.Writer

import scala.util.Try

import dd.interfaces.{CompResult, Document, Reporter, SimilarityStatus}
import play.api.libs.json.{JsArray, JsNull, JsNumber, JsObject, JsString, JsValue, Json}

/**
 * Reporter that serializes comparison results as JSON output.
 *
 * The reporter writes a top-level JSON array incrementally. Each eligible
 * document pair is emitted as one object containing the selected extra fields
 * from both documents and the comparison result metadata.
 *
 * @param writer output writer that receives the serialized JSON array
 * @param minTrue minimum number of comparator results marked as similar
 *                required for a document pair to be written
 * @param flushResults true when the writer should be flushed after each
 *                     emitted document pair
 * @param prettyPrint true when each emitted JSON object should be formatted
 *                    with indentation and line breaks
 */
class JsonReporter(writer: Writer,
                   minTrue: Int,
                   flushResults: Boolean = false,
                   prettyPrint: Boolean = false) extends Reporter:
  private val RecordSeparator: String = "\n"
  private var arrayStarted: Boolean = false
  private var rowWritten: Boolean = false
  private var closed: Boolean = false

  /**
   * Appends the pair to the JSON array when it has at least {@code minTrue}
   * similar results; the array is opened by the first written pair.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param otherFields extra fields written under "fields" as {original, current}
   * @param results comparator results of the pair; must not be empty
   * @return failure for empty results or a write error
   */
  override def writeResults(originalDoc: Document,
                            currentDoc: Document,
                            otherFields: Seq[String],
                            results: Seq[CompResult]): Try[Unit] = {
    for
      _ <- requireNonEmpty(results)
      _ <- writeRowIfEligible(originalDoc, currentDoc, otherFields, results)
    yield ()
  }

  /**
   * Closes the JSON array (writing "[]" when no pair was written) and the
   * writer.
   *
   * @return failure when the writer cannot be written or closed
   */
  override def close(): Try[Unit] =
    Try:
      closeArray()
      writer.close()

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
   * Writes the pair's JSON object, preceded by "," and a line break after an
   * earlier object, when it has at least {@code minTrue} {@code yes} results.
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
      Try:
        ensureArrayStarted()
        if rowWritten then writer.write(s",$RecordSeparator")
        val serialized: JsObject = serializeRow(originalDoc, currentDoc, otherFields, results)
        val json: String = if prettyPrint then Json.prettyPrint(serialized) else Json.stringify(serialized)
        writer.write(json)
        rowWritten = true
        flushIfRequested()
  }

  /**
   * Starts the top-level JSON array when the first row is written.
   */
  private def ensureArrayStarted(): Unit =
    if !arrayStarted then
      writer.write("[")
      writer.write(RecordSeparator)
      arrayStarted = true

  /**
   * Finishes the top-level JSON array exactly once.
   */
  private def closeArray(): Unit =
    if !closed then
      if !arrayStarted then writer.write("[]")
      else
        if rowWritten then writer.write(RecordSeparator)
        writer.write("]")
      closed = true

  /** Flushes the writer when immediate output was requested. */
  private def flushIfRequested(): Unit =
    if flushResults then writer.flush()

  /**
   * Serializes the current pair into one JSON object.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param otherFields extra field names
   * @param results comparator results of the current pair
   * @return {@code {"fields": {...}, "results": [...]}}
   */
  private def serializeRow(originalDoc: Document,
                           currentDoc: Document,
                           otherFields: Seq[String],
                           results: Seq[CompResult]): JsObject =
    Json.obj(
      "fields" -> JsObject(getOtherFields(originalDoc, currentDoc, otherFields)),
      "results" -> JsArray(results.map(serializeResult))
    )

  /**
   * Returns the extra fields of both documents.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param otherFields extra field names
   * @return per field, an object {"original": ..., "current": ...} whose
   *         values join repeated occurrences with "|"
   */
  private def getOtherFields(originalDoc: Document,
                             currentDoc: Document,
                             otherFields: Seq[String]): Seq[(String, JsValue)] =
    /**
     * Collects all occurrences of a document field as JSON.
     *
     * @param doc document whose field is read
     * @param oField field name to collect
     * @return JSON string with the occurrences joined by "|" (empty when absent)
     */
    def collectField(doc: Document, oField: String): JsValue =
      JsString(doc.fields.filter(_._1.equals(oField)).map(_._2).mkString("|"))

    otherFields.map:
      oField =>
        oField -> Json.obj(
          "original" -> collectField(originalDoc, oField),
          "current" -> collectField(currentDoc, oField)
        )

  /**
   * Serializes one comparison result into JSON.
   *
   * @param result comparison result to serialize
   * @return object with comparator, field, both raw values, both compared
   *         values (null when absent or empty), similarity and isSimilar
   */
  private def serializeResult(result: CompResult): JsObject =
    Json.obj(
      "comparator" -> result.name,
      "field" -> result.fieldName,
      "originalField" -> JsString(result.originalField),
      "currentField" -> JsString(result.currentField),
      "originalFieldOther" -> result.originalFieldOther.filter(_.nonEmpty).map(JsString.apply).getOrElse(JsNull),
      "currentFieldOther" -> result.currentFieldOther.filter(_.nonEmpty).map(JsString.apply).getOrElse(JsNull),
      "similarity" -> JsNumber(BigDecimal(result.similarity)),
      "isSimilar" -> similarityValue(result)
    )

  /**
   * Converts the status of a comparison result to JSON.
   *
   * @param result comparison result to convert
   * @return JSON string "yes", "no" or "undefined"
   */
  private def similarityValue(result: CompResult): JsValue =
    JsString(ReporterSimilarityStatus.displayValue(result))
