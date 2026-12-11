package dd.reporters

import java.io.File
import java.nio.file.Path

import scala.util.{Failure, Success, Try}

import dd.NGAnalyzer
import dd.interfaces.{CompResult, Document, Reporter, SimilarityStatus}
import org.apache.lucene.document
import org.apache.lucene.document.{Field, StoredField, TextField}
import org.apache.lucene.index.{IndexWriter, IndexWriterConfig}
import org.apache.lucene.store.{Directory, FSDirectory}

/**
 * Reporter that stores comparison results in a Lucene index.
 *
 * The report is written as flat stored fields compatible with the pipe reporter
 * output, while the configured field is indexed with the shared NGAnalyzer so
 * it can be searched by n-gram similarity.
 *
 * @param index directory of the report index (opened by the constructor)
 * @param fieldToIndex report field (after renaming) analyzed for searching;
 *                     every written pair must have it
 * @param append true to add to an existing index, false to recreate it
 * @param fieldNameMapping renames applied to the report field names, such as
 *                         "id_1" -> "id"
 * @param minTrue minimum number of {@code yes} results for a pair to be stored
 */
class LuceneReporter(index: String,
                     fieldToIndex: String,
                     append: Boolean = false,
                     fieldNameMapping: Map[String, String] = Map.empty,
                     minTrue: Int = 0) extends Reporter:
  private val indexPath: Path = new File(index).toPath
  private val directory: Directory = FSDirectory.open(indexPath)
  private val analyzer: NGAnalyzer = new NGAnalyzer()
  private val openMode: IndexWriterConfig.OpenMode =
    if append then IndexWriterConfig.OpenMode.CREATE_OR_APPEND
    else IndexWriterConfig.OpenMode.CREATE
  private val config: IndexWriterConfig = new IndexWriterConfig(analyzer).setOpenMode(openMode)
  private val writer: IndexWriter = new IndexWriter(directory, config)

  /**
   * Stores the pair as one Lucene document when it has at least
   * {@code minTrue} similar results (see {@link LuceneReporter.reportFields}).
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param otherFields extra fields stored as "<field>_1" and "<field>_2"
   * @param results comparator results of the pair
   * @return failure when {@code fieldToIndex} is missing or the index cannot be written
   */
  override def writeResults(originalDoc: Document,
                            currentDoc: Document,
                            otherFields: Seq[String],
                            results: Seq[CompResult]): Try[Unit] =
    if LuceneReporter.shouldWriteResults(results, minTrue) then
      val reportFields: Seq[(String, String)] = LuceneReporter.reportFields(originalDoc, currentDoc, otherFields, results, fieldNameMapping)
      addDocument(reportFields)
    else Success(())

  /**
   * Merges the index into one segment and closes the writer, the analyzer and
   * the directory; all are attempted even when one fails.
   * @return the first failure, or success
   */
  override def close(): Try[Unit] =
    val closedWriter: Try[Unit] = Try:
      writer.forceMerge(1)
      writer.close()
    val closedAnalyzer: Try[Unit] = Try(analyzer.close())
    val closedDirectory: Try[Unit] = Try(directory.close())

    Seq(closedWriter, closedAnalyzer, closedDirectory).collectFirst:
      case Failure(exception) => Failure(exception)
    .getOrElse(Success(()))

  /**
   * Adds one Lucene document for the current comparison.
   *
   * {@code fieldToIndex} is analyzed and stored; the other fields are only
   * stored. Repeated names (one set per comparator result) are kept.
   *
   * @param fields report fields to store
   * @return failure when {@code fieldToIndex} is absent or the write fails
   */
  private def addDocument(fields: Seq[(String, String)]): Try[Unit] =
    Try:
      val luceneDocument: document.Document = fields.foldLeft(new document.Document()):
        case (doc, (name, value)) =>
          if name == fieldToIndex then doc.add(new TextField(name, value, Field.Store.YES))
          else doc.add(new StoredField(name, value))
          doc

      require(fields.exists(_._1 == fieldToIndex), s"Field to index [$fieldToIndex] is not present in the report fields.")
      writer.addDocument(luceneDocument)

/** Field building shared by {@link LuceneReporter} and its tests. */
private[reporters] object LuceneReporter:
  private val fieldSeparator: String = "|"

  /**
   * Checks whether a comparison result set satisfies the reporter threshold.
   *
   * @param results comparison results produced for the current document pair
   * @param minTrue minimum number of {@code yes} results required
   * @return true when the pair has at least {@code minTrue} {@code yes} results
   */
  def shouldWriteResults(results: Seq[CompResult], minTrue: Int): Boolean =
    results.count(_.isSimilar == SimilarityStatus.yes) >= minTrue

  /**
   * Builds the flat field list stored in the Lucene report document, in the
   * same column order as {@link PipeReporter}: "<field>_1"/"<field>_2" per
   * extra field, then eight fields per result (repeated names).
   *
   * @param originalDoc source document used in the comparison
   * @param currentDoc candidate document being evaluated
   * @param otherFields additional field names included in the output
   * @param results comparison results produced for the document pair
   * @param fieldNameMapping optional field-name replacements applied before storing
   * @return report fields ready to be added to a Lucene document
   */
  def reportFields(originalDoc: Document,
                   currentDoc: Document,
                   otherFields: Seq[String],
                   results: Seq[CompResult],
                   fieldNameMapping: Map[String, String] = Map.empty): Seq[(String, String)] =
    val baseFields: Seq[(String, String)] = otherFields.flatMap:
      field =>
        Seq(
          s"${field.trim}_1" -> collectField(originalDoc, field),
          s"${field.trim}_2" -> collectField(currentDoc, field)
        )

    (baseFields ++ results.flatMap(resultFields)).map:
      case (fieldName, value) =>
        fieldNameMapping.getOrElse(fieldName, fieldName) -> value

  /**
   * Returns all values for a requested field as a single stored value.
   *
   * @param doc document that provides the field values
   * @param fieldName field name to collect
   * @return values joined with "|", or the empty string when absent
   */
  private def collectField(doc: Document,
                           fieldName: String): String =
    doc.fields.filter(_._1 == fieldName).map(_._2).mkString(fieldSeparator)

  /**
   * Returns the eight report fields of a comparator result.
   *
   * @param result comparison result to serialize
   * @return Comparator, Field, originalField, currentField, originalFieldOther,
   *         currentFieldOther (empty when absent), Similarity and isSimilar
   */
  private def resultFields(result: CompResult): Seq[(String, String)] =
    Seq(
      "Comparator" -> result.name,
      "Field" -> result.fieldName,
      "originalField" -> result.originalField,
      "currentField" -> result.currentField,
      "originalFieldOther" -> result.originalFieldOther.getOrElse(""),
      "currentFieldOther" -> result.currentFieldOther.getOrElse(""),
      "Similarity" -> result.similarity.toString,
      "isSimilar" -> ReporterSimilarityStatus.displayValue(result)
    )
