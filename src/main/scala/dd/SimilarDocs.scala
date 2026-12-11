package dd

import java.io.File
import java.util.concurrent.atomic.AtomicInteger

import scala.util.{Failure, Success, Try}

import dd.comparators.DiceComparator
import dd.configurators.ConfMain
import dd.configurators.ConfMain.{ConfiguredReporter, SimilarDocsConfig}
import dd.interfaces.{CompResult, Comparator, DocsFinder, DocsProducer, Document, Heuristics, PreparedComparator, Reporter}
import ox.{Fork, forkUser, par, supervised}

/**
 * Core similarity-processing pipeline for source documents.
 *
 * The public constructor receives only the JSON configuration file. The
 * configuration supplies the source producer, finder, comparators, reporters,
 * and reporter-specific output fields.
 *
 * For each source document the finder searches candidates by the source's
 * search field, every comparator scores each candidate, the optional
 * heuristic filters the pairs, and the reporters record the remaining ones.
 * When the finder has a search field and a threshold, a Dice comparator for
 * that field is added unless the configuration already has one.
 *
 * @param config parsed pipeline: producer, finder, comparators, reporters,
 *               auxiliary query, maximum candidates, parallelism and heuristic
 */
class SimilarDocs private[dd] (config: SimilarDocsConfig):
  /**
   * Creates a similarity pipeline from a JSON configuration file.
   *
   * @param configFile JSON configuration (see {@link ConfMain.parseSimilarDocsConfig})
   * @throws Exception when the configuration cannot be read or is invalid
   */
  def this(configFile: File) =
    this(ConfMain.parseSimilarDocsConfig(configFile).get)

  /**
   * Creates a pipeline without a source producer, to be driven by
   * {@link processSimilars} one document at a time.
   *
   * @param finder search of the candidates
   * @param filters comparators applied to every candidate
   * @param reporters destinations of the compared pairs
   * @param auxQuery optional extra query the candidates must match
   * @param maxDocs maximum candidates per source; the finder default when None
   * @param otherFields extra fields written by every reporter
   * @param heuristic optional rule that discards pairs not duplicated
   */
  private[dd] def this(finder: DocsFinder,
                       filters: Seq[Comparator],
                       reporters: Seq[Reporter],
                       auxQuery: Option[String],
                       maxDocs: Option[Int],
                       otherFields: Seq[String],
                       heuristic: Option[Heuristics] = None) =
    this(
      SimilarDocsConfig(
        producer = new DocsProducer {
          /** Returns no source documents for the finder-only constructor. */
          override def getDocuments: Iterator[Document] = Iterator.empty },
        finder = finder,
        comparators = filters,
        reporters = reporters.map(reporter => ConfiguredReporter(reporter, otherFields)),
        auxQuery = auxQuery,
        maxDocs = maxDocs,
        heuristic = heuristic
      )
    )

  private val finder: DocsFinder = config.finder
  private val filters: Seq[Comparator] =
    SimilarDocs.includeIndexedFieldDiceComparator(config.finder, config.comparators)
  private val reporters: Seq[ConfiguredReporter] = config.reporters
  private val auxQuery: Option[String] = config.auxQuery
  private val maxDocs: Option[Int] = config.maxDocs
  private val documentParallelism: Int = config.documentParallelism
  private val reporterLock: Object = new Object

  /**
   * Processes every document of the configured producer and then closes the
   * finder and the reporters, even when processing fails.
   *
   * @return failure of the first document that could not be processed, or of
   *         closing (added as suppressed when processing also failed)
   */
  def run(): Try[Unit] =
    closeAfter(processDocuments(config.producer.getDocuments, heuristic = config.heuristic))

  /**
   * Processes the source documents with {@code documentParallelism} workers
   * that share the iterator; progress is printed every 1,000 documents.
   *
   * @param docs source documents, read under a lock
   * @param recoverDocumentError called with a document and its error; a
   *                             failure stops all workers, a success skips the
   *                             document (default: fail)
   * @param heuristic optional rule that discards pairs not duplicated
   * @return failure of the first unrecovered document error
   */
  private[dd] def processDocuments(
      docs: Iterator[Document],
      recoverDocumentError: (Document, Throwable) => Try[Unit] = (_, exception) => Failure(exception),
      heuristic: Option[Heuristics] = None
  ): Try[Unit] =
    Try:
      supervised:
        val iterator: Iterator[Document] = docs
        val iteratorLock: Object = new Object
        val completed: AtomicInteger = AtomicInteger(0)

        /**
         * Takes the next document from the iterator shared by the workers.
         * @return the document, or None when the input is exhausted
         */
        def nextDocument(): Option[Document] =
          iteratorLock.synchronized:
            if iterator.hasNext then Some(iterator.next()) else None

        /**
         * Worker loop: processes documents until the shared iterator is
         * exhausted. Throws the error of a document that cannot be recovered.
         */
        def processWorker(): Unit =
          var next: Option[Document] = nextDocument()
          while next.nonEmpty do
            val document: Document = next.get
            processSimilars(document, heuristic).recoverWith:
              case exception => recoverDocumentError(document, exception)
            .get

            val pos: Int = completed.incrementAndGet()
            if pos % 1000 == 0 then println(s"+++$pos")
            next = nextDocument()

        val workers: Seq[Fork[Unit]] = (1 to documentParallelism).map(_ => forkUser(processWorker()))
        workers.foreach(_.join())

  /**
   * Searches, compares and reports the candidates of one source document.
   *
   * @param originalDoc source document; must have a value in the finder's search field
   * @param heuristic optional rule that discards pairs not duplicated
   * @return failure when the search field is missing, the search fails or a
   *         reporter cannot write
   */
  def processSimilars(originalDoc: Document,
                      heuristic: Option[Heuristics] = None): Try[Unit] =
    similar(originalDoc, heuristic).flatMap:
      _.foldLeft(Try(())):
        case (acc, (currentDoc, results)) =>
          acc.flatMap(_ => notifyReporters(originalDoc, currentDoc, results))

  /**
   * Closes the finder and every reporter; all are closed even when one fails.
   * @return the first failure, or success when everything was closed
   */
  def close(): Try[Unit] =
    val closeResults: Seq[Try[Unit]] = finder.close() +: reporters.map(_.reporter.close())
    closeResults.collectFirst:
      case Failure(exception) => Failure(exception)
    .getOrElse(Success(()))

  /**
   * Finds candidate documents and computes comparison results for them. The
   * query is the first value of the finder's search field in the source.
   *
   * @param originalDoc source document used in the search and comparison
   * @param heuristic optional duplicate heuristic applied to compared
   *                  candidate documents; when absent, all candidates remain
   * @return matched documents paired with their comparison results
   */
  private def similar(originalDoc: Document,
                      heuristic: Option[Heuristics]): Try[Iterator[(Document, Seq[CompResult])]] =
    for
      searchField <- finder.getSearchField.toRight(IllegalArgumentException("Empty search field")).toTry
      query <- originalDoc.fields.collectFirst:
        case (`searchField`, value) => value
      .toRight(IllegalArgumentException("Empty search field")).toTry
      producer <- maxDocs match
        case Some(value) => finder.findDocs(searchField, query, auxQuery, value)
        case None => finder.findDocs(searchField, query, auxQuery)
    yield
      val comparedDocuments: Iterator[(Document, Seq[CompResult])] = getResults(originalDoc, producer.getDocuments)
      heuristic match
        case None => comparedDocuments
        case Some(value) => comparedDocuments.filter:
          case (document, results) => value.isDuplicated(document, results)

  /**
   * Compares every candidate with the source, preparing the comparators for
   * the source only once.
   *
   * @param originalDoc source document
   * @param docs candidate documents
   * @return lazy iterator of each candidate with its comparator results
   */
  private def getResults(originalDoc: Document,
                         docs: Iterator[Document]): Iterator[(Document, Seq[CompResult])] =
    // The source document is processed once and reused for every candidate.
    val prepared: Seq[PreparedComparator] = filters.map(_.prepare(originalDoc))
    docs.map(doc => getResults(prepared, doc))

  /**
   * Runs all prepared comparators on one candidate in parallel.
   *
   * @param prepared comparators bound to the source document
   * @param currentDoc candidate document
   * @return the candidate with its results, in comparator order
   */
  private def getResults(prepared: Seq[PreparedComparator],
                         currentDoc: Document): (Document, Seq[CompResult]) =
    val results: Seq[CompResult] = par(prepared.map(comparator => () => comparator.compare(currentDoc)))
    (currentDoc, results)

  /**
   * Sends a pair to every reporter in order, under a lock so concurrent
   * workers do not interleave their output. Stops at the first failure.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param results comparator results of the pair
   * @return failure of the first reporter that could not write
   */
  private def notifyReporters(originalDoc: Document,
                              currentDoc: Document,
                              results: Seq[CompResult]): Try[Unit] =
    reporterLock.synchronized:
      reporters.foldLeft(Try(())):
        case (acc, configuredReporter) =>
          acc.flatMap:
            _ =>
              configuredReporter.reporter.writeResults(
                originalDoc,
                currentDoc,
                configuredReporter.otherFields,
                results
              )

  /**
   * Runs an operation and closes the similarity pipeline afterward.
   *
   * @param operation operation to execute before closing resources
   * @return result of the operation, preserving close failures when appropriate
   */
  private def closeAfter(operation: => Try[Unit]): Try[Unit] =
    val operationResult: Try[Unit] = Try(operation).flatten
    val closeResult: Try[Unit] = close()

    operationResult match
      case Success(_) => closeResult
      case Failure(exception) =>
        closeResult.failed.foreach(exception.addSuppressed)
        Failure(exception)

/**
 * Command-line entrypoint for the generic similarity-processing pipeline.
 *
 * This object accepts only a configuration file path. Runtime parameters that
 * used to be passed through the command line now belong to the configured
 * producer, finder, comparator, and reporter blocks.
 */
object SimilarDocs:
  private val requiredSchemaFields: Seq[String] = Seq("dbase", "id")

  /** Usage text, returned as the error message of invalid arguments. */
  private val usageMessage: String =
    """\nCheck for duplicated documents in a database/index.
      |
      |usage: SimilarDocs <configFile>
      |
      |<configFile>:
      |     JSON configuration file containing producer, finder, comparators, and reporters.""".stripMargin

  /**
   * Command-line entry point. Prints the error and exits with status 1 when
   * the run fails.
   *
   * @param args a single argument: the configuration file path, optionally
   *             given as {@code -confFile=path}
   */
  def main(args: Array[String]): Unit =
    run(args).recover:
      case exception =>
        Console.err.println(exception.getMessage)
        sys.exit(1)

  /**
   * Builds the pipeline from the configuration file and runs it.
   *
   * @param args command-line arguments
   * @return failure of argument parsing, configuration or processing
   */
  private def run(args: Array[String]): Try[Unit] =
    for
      configFile <- parseConfigFile(args)
      similarDocs <- Try(new SimilarDocs(configFile))
      _ <- similarDocs.run()
    yield ()

  /**
   * Reads the configuration file from the only argument, given either as a
   * plain path or as {@code -confFile=path}.
   *
   * @param args command-line arguments
   * @return the configuration file, or a failure carrying the usage text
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
   * Validates whether the input schema contains all required report identifiers.
   *
   * @param schema input CSV schema mapping column positions to field names
   * @return successful result when all required fields are present
   */
  private[dd] def requireSchemaFields(schema: Map[Int, String]): Try[Unit] =
    val schemaFields: Set[String] = schema.values.toSet
    val missing: Seq[String] = requiredSchemaFields.filterNot(schemaFields.contains)
    if missing.isEmpty then Success(())
    else
      Failure(IllegalArgumentException(s"Schema missing required field(s): ${missing.mkString(", ")}"))

  /**
   * Prepends required report fields while preserving caller-provided fields.
   *
   * @param otherFields additional fields requested by the user
   * @return report fields including required identifiers without duplicates
   */
  private[dd] def includeRequiredReportFields(otherFields: Seq[String]): Seq[String] =
    ConfMain.includeRequiredReportFields(otherFields)

  /**
   * Ensures the Lucene indexed field is also present in reportable comparison
   * results, without calculating the same Dice comparison twice.
   *
   * @param finder configured finder that supplies the indexed field and threshold
   * @param comparators comparator list parsed from configuration
   * @return comparator list with one Dice comparator for the indexed field
   */
  private[dd] def includeIndexedFieldDiceComparator(finder: DocsFinder,
                                                   comparators: Seq[Comparator]): Seq[Comparator] =
    (finder.getSearchField, finder.getMinSimilarity) match
      case (Some(searchField), Some(minSimilarity)) =>
        includeIndexedFieldDiceComparator(searchField, minSimilarity, comparators)
      case _ => comparators

  /**
   * Ensures the comparators include one Dice comparator for the indexed field.
   *
   * @param searchField Lucene indexed field
   * @param minSimilarity threshold of the Dice comparator, the same as the finder's
   * @param comparators comparator list parsed from configuration
   * @return comparator list with one Dice comparator for the indexed field
   */
  def includeIndexedFieldDiceComparator(searchField: String,
                                        minSimilarity: Double,
                                        comparators: Seq[Comparator]): Seq[Comparator] =
    if hasDiceComparatorFor(comparators, searchField) then comparators
    else DiceComparator(searchField, normalize = true, minSimilarity) +: comparators

  /**
   * Checks whether a Dice comparator already compares a field.
   *
   * @param comparators configured comparators
   * @param fieldName indexed field
   * @return true when a {@link DiceComparator} has that field name
   */
  private def hasDiceComparatorFor(comparators: Seq[Comparator],
                                   fieldName: String): Boolean =
    comparators.exists:
      case dice: DiceComparator => dice.fieldName == fieldName
      case _ => false
