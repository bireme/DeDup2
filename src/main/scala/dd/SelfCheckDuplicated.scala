package dd

import java.io.File
import java.nio.file.Files

import scala.collection.mutable
import scala.io.{Codec, Source}
import scala.util.{Failure, Success, Try, Using}

import dd.configurators.ConfMain
import dd.configurators.ConfMain.{ConfiguredReporter, SelfCheckCsvSourceConfig, SelfCheckDuplicatedConfig, SelfCheckMysqlSourceConfig, SimilarDocsConfig}
import dd.finders.LuceneDocsFinder
import dd.interfaces.{CompResult, DocsProducer, Document, Reporter}
import dd.producers.CSVProducer
import dd.tools.{CSV2Lucene, SQL2CSV}

/**
 * End-to-end self-check workflow for duplicate documents.
 *
 * The command receives the same JSON configuration file accepted by
 * SimilarDocs, prepares the configured producer as CSV, builds a temporary
 * Lucene index from that CSV, and processes the same CSV against the generated
 * index while skipping self-pairs.
 */
object SelfCheckDuplicated:
  /** Usage text, returned as the error message of invalid arguments. */
  private val usageMessage: String =
    """Check duplicated documents from a SQL result set using a temporary CSV/Lucene flow.
      |
      |usage: SelfCheckDuplicated <configFile>
      |
      |<configFile>:
      |     JSON configuration file containing producer/mysql or producer/csv, finder/lucene, comparators, and reporters.
      |
      |Optional JSON block:
      |     "selfCheckDuplicated": {
      |       "outCsvFile": "path/to/generated.csv",
      |       "index": "path/to/generated-lucene-index",
      |       "encoding": "utf-8",
      |       "fieldSeparator": "|"
      |     }
      |
      |     fieldSeparator is the field separator of the CSV generated from producer/mysql
      |     (one character, default '|'). producer/csv uses its own fieldSeparator.""".stripMargin

  /**
   * Command-line entry point; prints the error and exits with status 1 when
   * the workflow fails.
   *
   * @param args a single argument: the configuration file path, optionally
   *             given as {@code -confFile=path}
   */
  def main(args: Array[String]): Unit =
    run(args) match
      case Success(_) => println("Self duplicate check finished successfully!")
      case Failure(exception) =>
        Console.err.println(exception.getMessage)
        sys.exit(1)

  /**
   * Executes the complete self-duplicate detection workflow.
   *
   * The workflow loads the shared JSON configuration, prepares a CSV source,
   * creates a temporary Lucene index, and processes each source document against
   * the generated index while skipping comparisons between the same document.
   * An error on one document is printed and that document skipped.
   *
   * @param args command-line arguments containing the configuration file path
   * @return failure of the arguments, configuration, CSV export, indexing or
   *         closing the pipeline
   */
  def run(args: Array[String]): Try[Unit] =
    for
      configFile <- parseConfigFile(args)
      config <- ConfMain.parseSelfCheckDuplicatedConfig(configFile)
      index <- outputIndex(config)
      source <- prepareSource(config)
      _ = print(s"Generating Lucene index: $index ... ")
      _ <- CSV2Lucene.run(csv2LuceneArgs(config, source, index))
      _ = println("OK")
      csvProducer = new CSVProducer(
        source.csvFile,
        source.schema,
        source.hasHeader,
        source.fieldSeparator,
        source.encoding
      )
      _ = print("Generating similar documents ... ")
      similarDocs = createSimilarDocs(config, index)
      _ <- closeAfter(similarDocs):
        similarDocs.processDocuments(
          csvProducer.getDocuments,
          (document, ex) =>
            Console.err.println(s"Processing similars error. msg=${ex.toString} doc=${document.toString}")
            ex.printStackTrace()
            Success(()),
          heuristic = config.heuristic
        )
      _ = println("OK")
    yield ()

  /**
   * Parses the configuration file argument accepted by the command line entry point.
   *
   * @param args command-line arguments: a plain path or {@code -confFile=path}
   * @return configuration file, or a failure carrying the usage text
   */
  private def parseConfigFile(args: Array[String]): Try[File] =
    args.toSeq match
      case Seq(value) if value.startsWith("-confFile=") && value.length > "-confFile=".length =>
        Success(new File(value.substring("-confFile=".length)))
      case Seq(value) if value.nonEmpty && !value.startsWith("-") =>
        Success(new File(value))
      case _ =>
        Failure(IllegalArgumentException(usageMessage))

  /**
   * Resolves the CSV output file used for MySQL-backed self-checks.
   *
   * @param config parsed self-check configuration
   * @return configured CSV output path, or a new temporary file
   *         ("SelfCheckDuplicated-*.csv", not deleted afterwards)
   */
  private def outputCsvFile(config: SelfCheckDuplicatedConfig): Try[String] =
    Try(config.outCsvFile.getOrElse(Files.createTempFile("SelfCheckDuplicated-", ".csv").toFile.getAbsolutePath))

  /**
   * Resolves the Lucene index path used by the self-check workflow.
   *
   * @param config parsed self-check configuration
   * @return configured Lucene index path, or a new temporary directory
   *         ("CSV2Lucene-*", not deleted afterwards)
   */
  private def outputIndex(config: SelfCheckDuplicatedConfig): Try[String] =
    Try(config.index.getOrElse(Files.createTempDirectory("CSV2Lucene-").toFile.getAbsolutePath))

  /**
   * Prepares the configured producer as a CSV source.
   *
   * MySQL sources are exported to a generated CSV file and their schema is
   * derived from the header. CSV sources are reused directly from the
   * configuration.
   *
   * @param config parsed self-check configuration
   * @return prepared CSV source metadata, or a failure when the export fails
   *         or the schema lacks "dbase" or "id"
   */
  private def prepareSource(config: SelfCheckDuplicatedConfig): Try[PreparedCsvSource] =
    config.source match
      case SelfCheckMysqlSourceConfig(mysql) =>
        for
          csvFile <- outputCsvFile(config)
          _ = println(s"Generating CSV file: $csvFile...")
          _ <- SQL2CSV.exportRecords(mysql, csvFile, config.csvFieldSeparator)
          _ = println("CSV File generated.")
          schema <- schemaFromCsvHeader(csvFile, config.csvEncoding, config.csvFieldSeparator)
          _ <- SimilarDocs.requireSchemaFields(schema)
        yield PreparedCsvSource(
          csvFile = csvFile,
          schema = schema,
          hasHeader = true,
          fieldSeparator = config.csvFieldSeparator,
          encoding = config.csvEncoding
        )

      case SelfCheckCsvSourceConfig(csv) =>
        SimilarDocs.requireSchemaFields(csv.schema).map:
          _ =>
            PreparedCsvSource(
              csvFile = csv.csvFile,
              schema = csv.schema,
              hasHeader = csv.hasHeader,
              fieldSeparator = csv.fieldSeparator,
              encoding = csv.encoding
            )

  /**
   * Derives a positional schema from the first non-empty CSV header line.
   *
   * @param csvFile CSV file whose header should be inspected
   * @param encoding character encoding used to read the CSV file
   * @param fieldSeparator CSV field separator
   * @return trimmed header names by 0-based position, or a failure for an
   *         empty file, an empty header name or an unclosed quote
   */
  private def schemaFromCsvHeader(csvFile: String,
                                  encoding: String,
                                  fieldSeparator: Char): Try[Map[Int, String]] =
    val header: Try[String] = Using(Source.fromFile(csvFile)(using Codec(encoding))):
      source =>
        source.getLines()
          .find(_.trim.nonEmpty)
          .getOrElse(throw IllegalArgumentException(s"Empty CSV file: $csvFile"))

    header.flatMap(parseCsvLine(_, fieldSeparator)).flatMap:
      fields =>
        Try:
          if fields.isEmpty then throw IllegalArgumentException(s"Empty CSV header: $csvFile")
          fields.zipWithIndex.map:
            case (field, index) =>
              val normalized = field.trim
              if normalized.isEmpty then throw IllegalArgumentException(s"Empty CSV header field at position $index")
              index -> normalized
          .toMap

  /**
   * Parses one CSV line using RFC 4180-style quote handling.
   *
   * @param line CSV line to parse
   * @param fieldSeparator CSV field separator
   * @return field values with quotes removed and doubled quotes unescaped,
   *         or a failure for an unclosed quote
   */
  private[dd] def parseCsvLine(line: String, fieldSeparator: Char): Try[Seq[String]] =
    Try:
      val fields: mutable.ReusableBuilder[String, Vector[String]] = Vector.newBuilder[String]
      val current: StringBuilder = new StringBuilder
      var inQuotes: Boolean = false
      var index: Int = 0

      while index < line.length do
        val char: Char = line.charAt(index)
        if inQuotes && char == '"' && index + 1 < line.length && line.charAt(index + 1) == '"' then
          current.append('"')
          index += 1
        else if char == '"' then inQuotes = !inQuotes
        else if char == fieldSeparator && !inQuotes then
          fields += current.toString()
          current.clear()
        else current.append(char)

        index += 1

      if inQuotes then throw IllegalArgumentException("Invalid CSV header: unclosed quote")
      fields += current.toString()
      fields.result()

  /**
   * Builds the command-line arguments required by CSV2Lucene.
   *
   * @param config parsed self-check configuration
   * @param source prepared CSV source to index
   * @param index Lucene index path to create
   * @return CSV2Lucene options that index the finder's search field
   */
  private def csv2LuceneArgs(config: SelfCheckDuplicatedConfig,
                             source: PreparedCsvSource,
                             index: String): Array[String] =
    val required = Array(
      s"-csvFile=${source.csvFile}",
      s"-index=$index",
      s"-schema=${schemaArgument(source.schema)}",
      s"-fieldToIndex=${config.searchField}",
      s"-fieldSeparator=${source.fieldSeparator}",
      s"-encoding=${source.encoding}"
    )
    if source.hasHeader then required :+ "--hasHeader" else required

  /**
   * Serializes a positional schema into the inline schema format accepted by CSV2Lucene.
   *
   * @param schema schema mapping CSV positions to field names
   * @return "<pos>=<field>" entries joined by commas, in position order
   */
  private def schemaArgument(schema: Map[Int, String]): String =
    schema.toSeq.sortBy(_._1).map:
      case (index, field) => s"$index=$field"
    .mkString(",")

  /**
   * Creates the SimilarDocs pipeline used by the self-check workflow.
   *
   * The finder points to the freshly built Lucene index and all configured
   * reporters are wrapped so self-pairs are ignored.
   *
   * @param config parsed self-check configuration
   * @param index Lucene index path created for this run
   * @return configured SimilarDocs instance
   */
  private def createSimilarDocs(config: SelfCheckDuplicatedConfig,
                                index: String): SimilarDocs =
    new SimilarDocs(
      SimilarDocsConfig(
        producer = new DocsProducer:
          /**
           * Returns no documents: the CSV source is passed directly to
           * {@link SimilarDocs.processDocuments}.
           * @return an empty iterator
           */
          override def getDocuments: Iterator[Document] = Iterator.empty,
        finder = LuceneDocsFinder(index, config.searchField, config.minSimilarity),
        comparators = config.comparators,
        reporters = config.reporters.map:
          configured =>
            ConfiguredReporter(SelfPairSkippingReporter(configured.reporter), configured.otherFields),
        auxQuery = config.auxQuery,
        maxDocs = config.maxDocs,
        documentParallelism = config.documentParallelism,
        heuristic = config.heuristic
      )
    )

  /**
   * Runs an operation and closes the SimilarDocs pipeline afterward.
   *
   * @param similarDocs SimilarDocs instance whose resources must be closed
   * @param operation operation to execute before closing resources
   * @return the operation failure (with a close failure suppressed), or the
   *         close result when the operation succeeds
   */
  private def closeAfter(similarDocs: SimilarDocs)(operation: => Try[Unit]): Try[Unit] =
    val operationResult: Try[Unit] = Try(operation).flatten
    val closeResult: Try[Unit] = similarDocs.close()

    operationResult match
      case Success(_) => closeResult
      case Failure(exception) =>
        closeResult.failed.foreach(exception.addSuppressed)
        Failure(exception)

  /**
   * Metadata for the CSV source consumed by the self-check workflow.
   *
   * @param csvFile CSV file path
   * @param schema positional schema for the CSV file
   * @param hasHeader whether the CSV file contains a header row
   * @param fieldSeparator CSV field separator
   * @param encoding CSV file character encoding
   */
  private case class PreparedCsvSource(csvFile: String,
                                       schema: Map[Int, String],
                                       hasHeader: Boolean,
                                       fieldSeparator: Char,
                                       encoding: String)

  /**
   * Reporter wrapper that suppresses comparisons of a document with itself
   * (same "dbase" and "id") and the reverse of a pair already written (B-A
   * after A-B), since every document is also a source.
   *
   * @param delegate reporter that receives non-self comparison results
   */
  private case class SelfPairSkippingReporter(delegate: Reporter) extends Reporter:
    private val writtenPairs: mutable.Set[String] = mutable.HashSet.empty[String]

    /**
     * Forwards the pair to the delegate unless it is a self-pair or its ids
     * were already seen in either order. A pair counts as seen once checked,
     * even when the delegate then skips it (for example by minTrue).
     *
     * @param originalDoc source document
     * @param currentDoc candidate document
     * @param otherFields extra fields written by the delegate
     * @param results comparator results of the pair
     * @return the delegate's result, or success when the pair is skipped
     */
    override def writeResults(originalDoc: Document,
                              currentDoc: Document,
                              otherFields: Seq[String],
                              results: Seq[CompResult]): Try[Unit] =
      if sameDocument(originalDoc, currentDoc) || alreadyWritten(originalDoc, currentDoc) then Success(())
      else delegate.writeResults(originalDoc, currentDoc, otherFields, results)

    /**
     * Closes the wrapped reporter.
     *
     * @return the delegate's close result
     */
    override def close(): Try[Unit] = delegate.close()

    /**
     * Checks whether two documents have the same required identifiers.
     *
     * @param originalDoc source document used in the comparison
     * @param currentDoc candidate document being evaluated
     * @return true when the first "dbase" and "id" values are present in the
     *         source and equal in both documents
     */
    private def sameDocument(originalDoc: Document,
                             currentDoc: Document): Boolean =
      Seq("dbase", "id").forall:
        field =>
          firstField(originalDoc, field).exists(value => firstField(currentDoc, field).contains(value))

    /**
     * Checks whether the unordered ID pair has already been recorded.
     *
     * The pair key is stored in ascending lexical ID order so that the
     * original/current direction does not produce a different key.
     *
     * @param originalDoc source document used in the comparison
     * @param currentDoc candidate document being evaluated
     * @return true when the ID pair was already stored; false when newly
     *         stored or when a document has no "id"
     */
    private def alreadyWritten(originalDoc: Document,
                               currentDoc: Document): Boolean =
      (firstField(originalDoc, "id"), firstField(currentDoc, "id")) match
        case (Some(id1), Some(id2)) =>
          val id1id2: String =
            if id1.compareTo(id2) <= 0 then s"${id1}_${id2}" else s"${id2}_${id1}"

          writtenPairs.synchronized:
            if writtenPairs.contains(id1id2) then true
            else
              writtenPairs.add(id1id2)
              false
        case _ => false

    /**
     * Returns the first value associated with a field in a document.
     *
     * @param document document to inspect
     * @param field field name to retrieve
     * @return first field value when present
     */
    private def firstField(document: Document,
                           field: String): Option[String] =
      document.fields.collectFirst:
          case (`field`, value) => value
