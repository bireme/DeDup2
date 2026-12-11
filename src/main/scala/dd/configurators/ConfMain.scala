package dd.configurators

import java.io.{BufferedWriter, File}
import java.nio.charset.Charset
import java.nio.file.{Files, StandardOpenOption}

import scala.io.Source
import scala.util.{Try, Using}

import dd.comparators.{AuthorsComparator, DiceComparator, DoiComparator, ExactComparator, JaccardComparator, LevenshteinComparator, LevenshteinJaccardComparator, NGramComparator, NumberComparator, RegexComparator, UrlsComparator}
import dd.finders.LuceneDocsFinder
import dd.heuristics.{DirevHeuristic, LilacsMntHeuristic, LilacsMntamHeuristic, LilacsSasHeuristic, LilacsSasHeuristicThree, LilacsSasSourceHeuristic, LisHeuristic}
import dd.interfaces.{Comparator, DocsFinder, DocsProducer, Heuristics, Reporter}
import dd.producers.{CSVProducer, JsonProducer, LuceneProducer, MongoDBProducer, MongoDBProducerConfig, MySqlProducerConfig, MysqlProducer}
import dd.reporters.{ConsoleReporter, JsonReporter, LuceneReporter, MongoDBReporter, PipeReporter}
import dd.tools.Tools
import play.api.libs.json.{JsArray, JsLookupResult, JsObject, JsValue, Json}

/**
 * Parses the external JSON configuration used by the application.
 *
 * This object transforms the raw configuration document into the concrete
 * finder, comparator, and reporter instances consumed by the runtime pipeline,
 * centralizing validation and instantiation logic in one place.
 */
object ConfMain:
  /**
   * Reporter instance paired with the extra fields it should include in output.
   *
   * @param reporter configured reporter implementation
   * @param otherFields additional field names emitted by this reporter
   */
  case class ConfiguredReporter(reporter: Reporter,
                                otherFields: Seq[String])

  /**
   * Fully parsed SimilarDocs runtime configuration.
   *
   * @param producer source producer that supplies input documents
   * @param finder finder used to retrieve candidate documents
   * @param comparators comparison filters applied to each document pair
   * @param reporters reporters notified for accepted comparison results
   * @param heuristic optional duplicate heuristic used to filter candidate documents
   * @param auxQuery optional auxiliary query passed to the finder
   * @param maxDocs optional maximum number of candidate documents per source document
   * @param documentParallelism maximum number of source documents processed concurrently
   */
  case class SimilarDocsConfig(producer: DocsProducer,
                               finder: DocsFinder,
                               comparators: Seq[Comparator],
                               reporters: Seq[ConfiguredReporter],
                               auxQuery: Option[String],
                               maxDocs: Option[Int],
                               documentParallelism: Int = Runtime.getRuntime.availableProcessors().max(1),
                               heuristic: Option[Heuristics] = None)

  /**
   * Parsed CSV producer settings that can be reused without instantiating a producer.
   *
   * @param csvFile CSV file path
   * @param schema positional schema mapping column positions to field names
   * @param hasHeader whether the CSV file contains a header row
   * @param fieldSeparator CSV field separator
   * @param encoding CSV file character encoding
   */
  case class CsvProducerConfig(csvFile: String,
                               schema: Map[Int, String],
                               hasHeader: Boolean,
                               fieldSeparator: Char,
                               encoding: String)

  /**
   * Marker type for supported SelfCheckDuplicated producer sources.
   */
  sealed trait SelfCheckSourceConfig

  /**
   * Self-check source backed by a MySQL query.
   *
   * @param mysql parsed MySQL producer configuration
   */
  case class SelfCheckMysqlSourceConfig(mysql: MySqlProducerConfig) extends SelfCheckSourceConfig

  /**
   * Self-check source backed directly by a CSV file.
   *
   * @param csv parsed CSV producer configuration
   */
  case class SelfCheckCsvSourceConfig(csv: CsvProducerConfig) extends SelfCheckSourceConfig

  /**
   * Fully parsed SelfCheckDuplicated runtime configuration.
   *
   * @param source source producer configuration used by the self-check workflow
   * @param searchField Lucene field used for candidate retrieval
   * @param minSimilarity minimum Levenshtein-Jaccard similarity accepted by the Lucene finder
   * @param comparators comparison filters applied to each document pair
   * @param reporters reporters notified for accepted comparison results
   * @param heuristic optional duplicate heuristic used to filter candidate documents
   * @param auxQuery optional auxiliary query passed to the finder
   * @param maxDocs optional maximum number of candidate documents per source document
   * @param documentParallelism maximum number of source documents processed concurrently
   * @param csvEncoding encoding used for CSV generated from MySQL sources
   * @param outCsvFile optional CSV output path for MySQL sources
   * @param index optional Lucene index path for the generated self-check index
   * @param csvFieldSeparator field separator of the CSV generated from MySQL sources
   */
  case class SelfCheckDuplicatedConfig(source: SelfCheckSourceConfig,
                                       searchField: String,
                                       minSimilarity: Double,
                                       comparators: Seq[Comparator],
                                       reporters: Seq[ConfiguredReporter],
                                       auxQuery: Option[String],
                                       maxDocs: Option[Int],
                                       documentParallelism: Int,
                                       csvEncoding: String,
                                       outCsvFile: Option[String],
                                       index: Option[String],
                                       heuristic: Option[Heuristics] = None,
                                       csvFieldSeparator: Char = SelfCheckDefaultFieldSeparator)

  /** Default field separator of the CSV generated by SelfCheckDuplicated. */
  val SelfCheckDefaultFieldSeparator: Char = Tools.DefaultCsvFieldSeparator

  /**
   * Parses the field separator of the CSV generated by SelfCheckDuplicated.
   *
   * @param value configured separator, when present
   * @return the single separator character, or the pipe when absent or empty
   * @throws IllegalArgumentException for more than one character, a quote, a
   *         space or a line break
   */
  private[dd] def parseSelfCheckFieldSeparator(value: Option[String]): Char =
    value.filter(_.nonEmpty) match
      case None => SelfCheckDefaultFieldSeparator
      case Some(separator) if separator.length == 1 && !"\" \r\n".contains(separator.head) => separator.head
      case Some(separator) =>
        throw new IllegalArgumentException(
          s"Invalid 'selfCheckDuplicated/fieldSeparator': [$separator]. Use a single character other than quote, space or line break.")

  /**
   * Search options of a configuration, used to look up candidates of one
   * document without building the producer, the finder or the reporters.
   *
   * @param searchField Lucene field used for candidate retrieval
   * @param minSimilarity minimum similarity accepted by the Lucene finder
   * @param comparators comparison filters applied to each document pair
   * @param auxQuery optional auxiliary query passed to the finder
   * @param maxDocs optional maximum number of candidate documents
   * @param heuristic optional duplicate heuristic used to filter candidates
   */
  case class SearchConfig(searchField: String,
                          minSimilarity: Double,
                          comparators: Seq[Comparator],
                          auxQuery: Option[String],
                          maxDocs: Option[Int],
                          heuristic: Option[Heuristics])

  private val requiredReportFields: Seq[String] = Seq("dbase", "id")
  private val heuristicFactories: Map[String, () => Heuristics] = Map(
    "LilacsSasHeuristic" -> (() => new LilacsSasHeuristic),
    "dd.heuristics.LilacsSasHeuristic" -> (() => new LilacsSasHeuristic),
    "LilacsSasHeuristicThree" -> (() => new LilacsSasHeuristicThree),
    "dd.heuristics.LilacsSasHeuristicThree" -> (() => new LilacsSasHeuristicThree),
    "DirevHeuristic" -> (() => new DirevHeuristic),
    "dd.heuristics.DirevHeuristic" -> (() => new DirevHeuristic),
    "LisHeuristic" -> (() => new LisHeuristic),
    "dd.heuristics.LisHeuristic" -> (() => new LisHeuristic),
    "LilacsSasSourceHeuristic" -> (() => new LilacsSasSourceHeuristic),
    "dd.heuristics.LilacsSasSourceHeuristic" -> (() => new LilacsSasSourceHeuristic),
    "LilacsMntHeuristic" -> (() => new LilacsMntHeuristic),
    "dd.heuristics.LilacsMntHeuristic" -> (() => new LilacsMntHeuristic),
    "LilacsMntamHeuristic" -> (() => new LilacsMntamHeuristic),
    "dd.heuristics.LilacsMntamHeuristic" -> (() => new LilacsMntamHeuristic)
  )

  /**
   * Parses the finder, comparators and reporters of a configuration file,
   * ignoring the producer. The Lucene index is opened and the reporter
   * outputs are created.
   *
   * @param jsonFile configuration file to parse
   * @return configured finder, comparators, and reporters, or a failure for
   *         an unreadable file or an invalid or incomplete configuration
   */
  def parseConfig(jsonFile: File): Try[(DocsFinder, Seq[Comparator], Seq[Reporter])] =
    Using(Source.fromFile(jsonFile)):
      _.getLines().mkString("\n")
    .map(parseConfig)

  /**
   * Parses the complete SimilarDocs configuration, including the source
   * producer and runtime finder options.
   *
   * Opens the Lucene index and creates the reporter outputs (files are
   * truncated, a MongoDB collection may be dropped).
   *
   * @param jsonFile configuration file to parse
   * @return configured source producer, finder, comparators, and reporters,
   *         or a failure for an unreadable file or an invalid configuration
   */
  def parseSimilarDocsConfig(jsonFile: File): Try[SimilarDocsConfig] =
    Using(Source.fromFile(jsonFile)):
      _.getLines().mkString("\n")
    .map(parseSimilarDocsConfig)

  /**
   * Parses the self-check configuration from the same JSON document accepted by
   * SimilarDocs. The producer may be either MySQL or CSV. MySQL input is first
   * exported to CSV; CSV input is indexed directly.
   *
   * "finder/lucene/index" is not read: the index is generated by the
   * workflow. Options of the "selfCheckDuplicated" block are optional.
   *
   * @param jsonFile configuration file to parse
   * @return configured source, Lucene options, comparators, and reporters,
   *         or a failure for an unreadable file or an invalid configuration
   */
  def parseSelfCheckDuplicatedConfig(jsonFile: File): Try[SelfCheckDuplicatedConfig] =
    Using(Source.fromFile(jsonFile)):
      _.getLines().mkString("\n")
    .map(parseSelfCheckDuplicatedConfig)

  /**
   * Parses the search options of a configuration: Lucene search field,
   * similarity threshold, auxiliary query, maximum candidates, comparators
   * and heuristic. The producer, the Lucene index and the reporters are not
   * opened.
   *
   * @param jsonFile configuration file to parse
   * @return configured search options, or a failure for an unreadable file
   *         or an invalid configuration
   */
  def parseSearchConfig(jsonFile: File): Try[SearchConfig] =
    Using(Source.fromFile(jsonFile)):
      _.getLines().mkString("\n")
    .flatMap(jsonStr => Try(parseSearchConfig(jsonStr)))

  /**
   * Parses the search options of a configuration from raw JSON.
   *
   * @param jsonStr raw JSON content to parse
   * @return configured search options
   * @throws IllegalArgumentException for missing or invalid search options,
   *         comparators or heuristic
   */
  private[dd] def parseSearchConfig(jsonStr: String): SearchConfig =
    val json: JsValue = Json.parse(jsonStr)
    val lucene: JsLookupResult = json \ "finder" \ "lucene"
    val (searchField, comparators) = parseSimilarityConfig(jsonStr)

    SearchConfig(
      searchField = searchField,
      minSimilarity = parseLuceneMinSimilarity(lucene),
      comparators = comparators,
      auxQuery = (lucene \ "auxQuery").asOpt[String].filter(_.nonEmpty),
      maxDocs = (lucene \ "maxDocs").asOpt[Int],
      heuristic = parseHeuristic(json)
    )

  /**
   * Parses only the Lucene search field and comparators from the application
   * configuration.
   *
   * This is useful for workflows that create their own finder and reporters but
   * still want to reuse the comparator configuration syntax.
   *
   * @param jsonFile configuration file to parse
   * @return configured Lucene search field and comparators, or a failure for
   *         an unreadable file or an invalid configuration
   */
  def parseSimilarityConfig(jsonFile: File): Try[(String, Seq[Comparator])] =
    Using(Source.fromFile(jsonFile)):
      _.getLines().mkString("\n")
    .map(parseSimilarityConfig)

  /**
   * Parses the finder, comparators and reporters from raw JSON.
   *
   * @param jsonStr raw JSON content to parse
   * @return configured finder, comparators, and reporters
   * @throws IllegalArgumentException when a block is missing or invalid
   */
  private def parseConfig(jsonStr: String): (DocsFinder, Seq[Comparator], Seq[Reporter]) =
    val json: JsValue = Json.parse(jsonStr)

    val finder: DocsFinder = parseFinder(json)

    val comparators: Seq[Comparator] =
      (json \ "comparators").asOpt[JsArray]
        .map(parseComparators(_, jsonStr))
        .getOrElse(throw new IllegalArgumentException(s"Missing valid comparators: $jsonStr"))

    val reporters: Seq[Reporter] =
      (json \ "reporters").asOpt[JsArray]
        .map(parseConfiguredReporters(_, jsonStr).map(_.reporter))
        .getOrElse(throw new IllegalArgumentException(s"Missing valid reporters: $jsonStr"))

    (finder, comparators, reporters)

  /**
   * Parses the complete SimilarDocs configuration from raw JSON.
   *
   * Every reporter gets "dbase" and "id" prepended to its otherFields.
   *
   * @param jsonStr raw JSON content to parse
   * @return configured source producer, finder, comparators, and reporters
   * @throws IllegalArgumentException when a block is missing or invalid
   */
  private[dd] def parseSimilarDocsConfig(jsonStr: String): SimilarDocsConfig =
    val json: JsValue = Json.parse(jsonStr)

    val producer: DocsProducer =
      (json \ "producer").asOpt[JsObject]
        .map(parseProducer(_, jsonStr))
        .getOrElse(throw new IllegalArgumentException(s"Missing valid producer: $jsonStr"))

    val finder: DocsFinder = parseFinder(json)

    val comparators: Seq[Comparator] =
      (json \ "comparators").asOpt[JsArray]
        .map(parseComparators(_, jsonStr))
        .getOrElse(throw new IllegalArgumentException(s"Missing valid comparators: $jsonStr"))

    val reporters: Seq[ConfiguredReporter] =
      (json \ "reporters").asOpt[JsArray]
        .map(parseConfiguredReporters(_, jsonStr))
        .getOrElse(throw new IllegalArgumentException(s"Missing valid reporters: $jsonStr"))

    val heuristic: Option[Heuristics] = parseHeuristic(json)

    val lucene: JsLookupResult = json \ "finder" \ "lucene"
    SimilarDocsConfig(
      producer = producer,
      finder = finder,
      comparators = comparators,
      reporters = reporters,
      auxQuery = (lucene \ "auxQuery").asOpt[String].filter(_.nonEmpty),
      maxDocs = (lucene \ "maxDocs").asOpt[Int],
      documentParallelism = parseDocumentParallelism(json),
      heuristic = heuristic
    )

  /**
   * Parses the SelfCheckDuplicated configuration from raw JSON.
   *
   * @param jsonStr raw JSON content to parse
   * @return configured self-check workflow
   * @throws IllegalArgumentException when a block is missing or invalid, or
   *         the producer is neither MySQL nor CSV
   */
  private[dd] def parseSelfCheckDuplicatedConfig(jsonStr: String): SelfCheckDuplicatedConfig =
    val json: JsValue = Json.parse(jsonStr)

    val source: SelfCheckSourceConfig =
      (json \ "producer").asOpt[JsObject]
        .map(parseSelfCheckSource)
        .getOrElse(throw new IllegalArgumentException("SelfCheckDuplicated requires 'producer/mysql' or 'producer/csv'"))

    val lucene: JsLookupResult = json \ "finder" \ "lucene"
    val searchField: String =
      (lucene \ "searchField").asOpt[String].getOrElse(throw new IllegalArgumentException("Missing 'finder/lucene/searchField'"))
    val minSimilarity: Double = parseLuceneMinSimilarity(lucene)

    val comparators: Seq[Comparator] =
      (json \ "comparators").asOpt[JsArray]
        .map(parseComparators(_, jsonStr))
        .getOrElse(throw new IllegalArgumentException(s"Missing valid comparators: $jsonStr"))

    val reporters: Seq[ConfiguredReporter] =
      (json \ "reporters").asOpt[JsArray]
        .map(parseConfiguredReporters(_, jsonStr))
        .getOrElse(throw new IllegalArgumentException(s"Missing valid reporters: $jsonStr"))

    val heuristic: Option[Heuristics] = parseHeuristic(json)

    val selfCheck: JsLookupResult = json \ "selfCheckDuplicated"
    SelfCheckDuplicatedConfig(
      source = source,
      searchField = searchField,
      minSimilarity = minSimilarity,
      comparators = comparators,
      reporters = reporters,
      auxQuery = (lucene \ "auxQuery").asOpt[String].filter(_.nonEmpty),
      maxDocs = (lucene \ "maxDocs").asOpt[Int],
      documentParallelism = parseDocumentParallelism(json),
      csvEncoding = (selfCheck \ "encoding").asOpt[String].filter(_.nonEmpty).getOrElse("utf-8"),
      outCsvFile = (selfCheck \ "outCsvFile").asOpt[String].filter(_.nonEmpty),
      index = (selfCheck \ "index").asOpt[String].filter(_.nonEmpty),
      heuristic = heuristic,
      csvFieldSeparator = parseSelfCheckFieldSeparator((selfCheck \ "fieldSeparator").asOpt[String])
    )

  /**
   * Resolves the optional heuristic name configured at the document root.
   *
   * @param json raw application configuration
   * @return a new instance of the heuristic named by "heuristic" (simple or
   *         fully qualified class name), or {@code None} when no name is present
   * @throws IllegalArgumentException for an unknown name
   */
  private def parseHeuristic(json: JsValue): Option[Heuristics] =
    (json \ "heuristic").asOpt[String].map(_.trim).filter(_.nonEmpty).map:
      name =>
        heuristicFactories.get(name) match
          case Some(factory) => factory()
          case None => throw new IllegalArgumentException(s"Unknown heuristic: $name")

  /**
   * Parses the Lucene search field and comparator definitions from raw JSON.
   *
   * "finder/lucene/minSimilarity" is validated but not returned.
   *
   * @param jsonStr raw JSON content to parse
   * @return configured Lucene search field and comparators
   * @throws IllegalArgumentException when the search field, the minimum
   *         similarity or the comparators are missing or invalid
   */
  private[dd] def parseSimilarityConfig(jsonStr: String): (String, Seq[Comparator]) =
    val json: JsValue = Json.parse(jsonStr)

    val lucene: JsLookupResult = json \ "finder" \ "lucene"
    val searchField: String =
      (lucene \ "searchField").asOpt[String].getOrElse(throw new IllegalArgumentException("Missing 'finder/lucene/searchField'"))
    parseLuceneMinSimilarity(lucene)

    val comparators: Seq[Comparator] =
      (json \ "comparators").asOpt[JsArray]
        .map(parseComparators(_, jsonStr))
        .getOrElse(throw new IllegalArgumentException(s"Missing valid comparators: $jsonStr"))

    (searchField, comparators)

  /**
   * Creates the source producer from the first key found, in this order:
   * "csv", "json", "lucene", "mysql", "mongoDB" (or "mongodb").
   *
   * @param json JSON object containing one producer declaration
   * @param jsonStr raw JSON content used in error reporting
   * @return configured source producer
   * @throws IllegalArgumentException when no known producer key is present
   */
  private def parseProducer(json: JsObject,
                            jsonStr: String): DocsProducer =
    val map: collection.Map[String, JsValue] = json.value
    if map.contains("csv") then parseCSVProducer(map("csv").as[JsObject])
    else if map.contains("json") then parseJsonProducer(map("json").as[JsObject])
    else if map.contains("lucene") then parseLuceneProducer(map("lucene").as[JsObject])
    else if map.contains("mysql") then parseMysqlProducer(map("mysql").as[JsObject])
    else if map.contains("mongoDB") then parseMongoDBProducer(map("mongoDB").as[JsObject])
    else if map.contains("mongodb") then parseMongoDBProducer(map("mongodb").as[JsObject])
    else throw new IllegalArgumentException(s"Invalid producer: $jsonStr")

  /**
   * Creates a CSV producer (see {@link parseCSVProducerConfig}).
   *
   * @param json JSON object containing the CSV producer configuration
   * @return configured CSV producer
   */
  private def parseCSVProducer(json: JsObject): CSVProducer =
    val config: CsvProducerConfig = parseCSVProducerConfig(json)
    new CSVProducer(
      csv = config.csvFile,
      schema = config.schema,
      hasHeader = config.hasHeader,
      fieldSeparator = config.fieldSeparator,
      csvFileEncoding = config.encoding
    )

  /**
   * Parses CSV producer settings without opening the CSV file.
   *
   * This is used by SelfCheckDuplicated so it can reuse the configured CSV
   * file and schema while building its temporary Lucene index.
   *
   * Keys: "file" and "schema" (inline or "file=<path>") are required;
   * "hasHeader" (false), "fieldSeparator" or "fieldSep" ('|') and "encoding"
   * ("utf-8") are optional.
   *
   * @param json JSON object containing the CSV producer configuration
   * @return parsed CSV producer configuration
   * @throws IllegalArgumentException for a missing key, an invalid schema or
   *         a schema without "dbase" and "id"
   */
  private def parseCSVProducerConfig(json: JsObject): CsvProducerConfig =
    val map: collection.Map[String, JsValue] = json.value
    val schemaContent: String = readSchema(requiredString(map, "schema").trim)
    val schema: Map[Int, String] = parseSchema(schemaContent)
    requireSchemaFields(schema)

    CsvProducerConfig(
      csvFile = requiredString(map, "file"),
      schema = schema,
      hasHeader = map.get("hasHeader").flatMap(_.asOpt[Boolean]).getOrElse(false),
      fieldSeparator = optionalString(map, "fieldSeparator")
        .orElse(optionalString(map, "fieldSep"))
        .flatMap(_.headOption)
        .getOrElse(Tools.DefaultCsvFieldSeparator),
      encoding = optionalString(map, "encoding").getOrElse("utf-8")
    )

  /**
   * Creates a JSON producer from "input" (or "file", or "json": a path or raw
   * JSON), optional "fields" mappings and "encoding" ("utf-8").
   *
   * @param json JSON object containing the JSON producer configuration
   * @return configured JSON producer
   * @throws IllegalArgumentException when the input is missing or a mapping is invalid
   */
  private def parseJsonProducer(json: JsObject): JsonProducer =
    val map: collection.Map[String, JsValue] = json.value
    new JsonProducer(
      input = optionalString(map, "input")
        .orElse(optionalString(map, "file"))
        .orElse(optionalString(map, "json"))
        .getOrElse(throw new IllegalArgumentException("Missing 'input'")),
      fields = optionalStringSeq(map, "fields"),
      encoding = optionalString(map, "encoding").getOrElse("utf-8")
    )

  /**
   * Creates a Lucene producer from "index", optional "search" (Lucene query)
   * and optional "fields". The index is opened immediately.
   *
   * @param json JSON object containing the Lucene producer configuration
   * @return configured Lucene producer
   * @throws IllegalArgumentException when "index" is missing
   */
  private def parseLuceneProducer(json: JsObject): LuceneProducer =
    val map: collection.Map[String, JsValue] = json.value
    new LuceneProducer(
      indexPath = requiredString(map, "index"),
      search = optionalString(map, "search"),
      fields = optionalStringSeq(map, "fields")
    )

  /**
   * Creates a MySQL producer (see {@link parseMysqlProducerConfig}); no
   * connection is opened until the documents are read.
   *
   * @param json JSON object containing the MySQL producer configuration
   * @return configured MySQL producer
   */
  private def parseMysqlProducer(json: JsObject): MysqlProducer =
    new MysqlProducer(parseMysqlProducerConfig(json))

  /**
   * Creates a MongoDB producer: "database" and "collection" are required;
   * "query", "projection", "host", "port", "user", "password", "fields" and
   * "noCursorTimeout" (true) are optional.
   *
   * @param json JSON object containing the MongoDB producer configuration
   * @return configured MongoDB producer
   * @throws IllegalArgumentException for a missing key or an invalid mapping
   */
  private def parseMongoDBProducer(json: JsObject): MongoDBProducer =
    val map: collection.Map[String, JsValue] = json.value
    new MongoDBProducer(
      MongoDBProducerConfig(
        database = requiredString(map, "database"),
        collection = requiredString(map, "collection"),
        query = optionalString(map, "query"),
        projection = optionalString(map, "projection"),
        host = optionalString(map, "host"),
        port = optionalInt(map, "port"),
        user = optionalString(map, "user"),
        password = optionalString(map, "password"),
        fields = optionalStringSeq(map, "fields"),
        noCursorTimeout = map.get("noCursorTimeout").flatMap(_.asOpt[Boolean]).getOrElse(true)
      )
    )

  /**
   * Parses MySQL producer settings without opening a database connection.
   *
   * This is used by SimilarDocs and SelfCheckDuplicated to centralize the
   * JSON-to-configuration conversion for MySQL-backed sources. The optional
   * `splitDocumentField` property names a JSON-array field whose occurrences
   * are emitted as separate documents instead of one `//@//`-joined value.
   *
   * The optional `credentials` property names a profile of the credentials
   * file whose user and password are used instead of `user` and `pswd`.
   * Each key also accepts a short alias (host, port, dbnm, user, pswd, sqlf,
   * sqls); the port defaults to 3306. Without `repetitiveFields` (or
   * `repetitiveField`) the title is repetitive, as in SQL2Lucene; an empty
   * list disables the split. The separator is `repetitiveSep`, by default "//@//".
   *
   * @param json JSON object containing the MySQL producer configuration
   * @return parsed MySQL producer configuration
   * @throws IllegalArgumentException for a missing key or unreadable credentials
   */
  private[dd] def parseMysqlProducerConfig(json: JsObject): MySqlProducerConfig =
    val map: collection.Map[String, JsValue] = json.value
    val (user, password) =
      optionalString(map, "credentials") match
        case Some(profile) => readCredentials(credentialsFile, profile).get
        case None =>
          (optionalString(map, "mySqlUser").orElse(optionalString(map, "user")).getOrElse(throw new IllegalArgumentException("Missing 'mySqlUser'")),
           optionalString(map, "mySqlPassword").orElse(optionalString(map, "pswd")).getOrElse(throw new IllegalArgumentException("Missing 'mySqlPassword'")))
    // Same defaults as SQL2Lucene, so the index and the checked documents are split alike.
    val repetitiveFields: Option[Set[String]] =
      Seq("repetitiveFields", "repetitiveField").find(map.contains) match
        case Some(key) => Some(optionalStringSeq(map, key).getOrElse(Seq.empty).toSet)
        case None => Some(Set(MysqlProducer.DefaultRepetitiveField))
    MySqlProducerConfig(
      mySqlHost = optionalString(map, "mySqlHost").orElse(optionalString(map, "host")).getOrElse(throw new IllegalArgumentException("Missing 'mySqlHost'")),
      mySqlPort = optionalInt(map, "mySqlPort").orElse(optionalInt(map, "port")).getOrElse(3306),
      mySqlDbname = optionalString(map, "mySqlDbname").orElse(optionalString(map, "dbnm")).getOrElse(throw new IllegalArgumentException("Missing 'mySqlDbname'")),
      mySqlUser = user,
      mySqlPassword = password,
      sqlfs = optionalStringSeq(map, "sqlfs")
        .orElse(optionalStringSeq(map, "sqlf"))
        .orElse(optionalStringSeq(map, "sqls"))
        .getOrElse(throw new IllegalArgumentException("Missing 'sqlfs'")),
      sqlEncoding = optionalString(map, "sqlEncoding").getOrElse("utf-8"),
      jsonFields = parseJsonFields(map),
      repetitiveFields = repetitiveFields,
      repetitiveSep = optionalString(map, "repetitiveSep").orElse(Some(MysqlProducer.DefaultRepetitiveSep)),
      splitDocumentField = optionalString(map, "splitDocumentField")
    )

  /**
   * Resolves the credentials file path.
   *
   * The path comes from the `dedup.credentials` system property, then from the
   * `DEDUP_CREDENTIALS` environment variable, and defaults to `conf/credenciais.txt`.
   *
   * @return credentials file path
   */
  private[dd] def credentialsFile: java.nio.file.Path =
    java.nio.file.Paths.get(
      sys.props.get("dedup.credentials")
        .orElse(sys.env.get("DEDUP_CREDENTIALS"))
        .getOrElse("conf/credenciais.txt"))

  /**
   * Reads the user and password of a profile from a credentials file.
   *
   * The file uses the Java properties format with the keys
   * `<profile>.user` and `<profile>.pswd`. Error messages name the missing
   * key but never include credential values.
   *
   * @param file credentials file path
   * @param profile credentials profile name
   * @return trimmed user and password of the profile, or a failure when the
   *         file does not exist or a key is missing or blank
   */
  private[dd] def readCredentials(file: java.nio.file.Path,
                                  profile: String): Try[(String, String)] =
    Try:
      val properties = new java.util.Properties()
      Using.resource(Files.newBufferedReader(file, java.nio.charset.StandardCharsets.UTF_8))(properties.load)

      /**
       * Reads a required key of the profile.
       * @param key "user" or "pswd"
       * @return trimmed value
       * @throws IllegalArgumentException when the key is missing or blank
       */
      def value(key: String): String =
        Option(properties.getProperty(s"$profile.$key")).map(_.trim).filter(_.nonEmpty)
          .getOrElse(throw new IllegalArgumentException(s"Missing '$profile.$key' in credentials file $file"))

      (value("user"), value("pswd"))
    .recoverWith:
      case _: java.nio.file.NoSuchFileException =>
        scala.util.Failure(new IllegalArgumentException(s"Credentials file not found: $file"))

  /**
   * Parses the producer source supported by SelfCheckDuplicated.
   *
   * Self-check accepts MySQL and CSV sources. MongoDB is intentionally excluded
   * because the workflow currently prepares a CSV source before creating the
   * temporary Lucene index.
   *
   * @param json JSON object containing a supported producer declaration
   * @return parsed self-check source configuration ("mysql" wins when both are present)
   * @throws IllegalArgumentException when neither "mysql" nor "csv" is present
   */
  private def parseSelfCheckSource(json: JsObject): SelfCheckSourceConfig =
    val map: collection.Map[String, JsValue] = json.value
    if map.contains("mysql") then SelfCheckMysqlSourceConfig(parseMysqlProducerConfig(map("mysql").as[JsObject]))
    else if map.contains("csv") then SelfCheckCsvSourceConfig(parseCSVProducerConfig(map("csv").as[JsObject]))
    else throw new IllegalArgumentException("SelfCheckDuplicated requires 'producer/mysql' or 'producer/csv'")

  /**
   * Creates the Lucene finder from "finder/lucene": "index", "searchField"
   * and "minSimilarity" are required. The index is opened immediately.
   *
   * @param json parsed root configuration
   * @return configured finder
   * @throws IllegalArgumentException for a missing or invalid option
   */
  private def parseFinder(json: JsValue): DocsFinder =
    val lucene: JsLookupResult = json \ "finder" \ "lucene"
    new LuceneDocsFinder(
      (lucene \ "index").asOpt[String].getOrElse(throw new IllegalArgumentException("Missing 'finder/lucene/index'")),
      (lucene \ "searchField").asOpt[String].getOrElse(throw new IllegalArgumentException("Missing 'finder/lucene/searchField'")),
      parseLuceneMinSimilarity(lucene)
    )

  /**
   * Reads and validates the Lucene minimum similarity setting.
   * @param lucene Lucene configuration object
   * @return "minSimilarity", between 0.0 and 1.0
   * @throws IllegalArgumentException when it is missing or out of range
   */
  private def parseLuceneMinSimilarity(lucene: JsLookupResult): Double =
    val value: Double = (lucene \ "minSimilarity").asOpt[Double]
      .getOrElse(throw new IllegalArgumentException("Missing 'finder/lucene/minSimilarity'"))
    if value < 0.0 || value > 1.0 then
      throw new IllegalArgumentException("'finder/lucene/minSimilarity' must be between 0.0 and 1.0")
    value

  /**
   * Reads the configured document worker parallelism.
   * @param json root configuration object
   * @return "documentParallelism" (or "parallelism"), by default the number
   *         of available processors
   * @throws IllegalArgumentException when the value is not positive
   */
  private def parseDocumentParallelism(json: JsValue): Int =
    val default = Runtime.getRuntime.availableProcessors().max(1)
    val value = (json \ "documentParallelism").asOpt[Int]
      .orElse((json \ "parallelism").asOpt[Int])
      .getOrElse(default)
    if value <= 0 then throw new IllegalArgumentException("'documentParallelism' must be greater than zero")
    value

  /**
   * Creates the comparators, in configuration order.
   *
   * @param jarray array of objects, each with one comparator key
   * @param jsonStr raw JSON content, used in error messages
   * @return comparator instances
   * @throws IllegalArgumentException "Invalid comparator parameter: ..." for
   *         the first invalid entry
   */
  private def parseComparators(jarray: JsArray,
                               jsonStr: String): Seq[Comparator] =
    jarray.as[Seq[JsObject]].map(_.value).map:
      map =>
        Try(parseComparator(map, jsonStr)).fold(
          exception => throw new IllegalArgumentException(s"Invalid comparator parameter: ${exception.getMessage}", exception),
          identity
        )

  /**
   * Creates the reporters, in configuration order. Their outputs are opened
   * immediately.
   *
   * @param jarray array of objects, each with one reporter key
   * @param jsonStr raw JSON content, used in error messages
   * @return reporters with their extra output fields
   * @throws IllegalArgumentException "Invalid reporter parameter: ..." for
   *         the first invalid entry
   */
  private def parseConfiguredReporters(jarray: JsArray,
                                       jsonStr: String): Seq[ConfiguredReporter] =
    jarray.as[Seq[JsObject]].map(_.value).map:
      map =>
        Try(parseConfiguredReporter(map, jsonStr)).fold(
          exception => throw new IllegalArgumentException(s"Invalid reporter parameter: ${exception.getMessage}", exception),
          identity
        )

  /**
   * Parses a single comparator entry from the configuration map.
   *
   * Recognized keys: exact, dice, levenshtein, jaccard, levenshteinJaccard,
   * ngram, regex, number, authors, urls and doi.
   *
   * @param map JSON map containing one comparator declaration
   * @param jsonStr raw JSON content used in error reporting
   * @return configured comparator instance
   * @throws IllegalArgumentException for an unknown key or invalid options
   */
  private def parseComparator(map: collection.Map[String, JsValue],
                              jsonStr: String): Comparator =
    if map.contains("exact") then parseExactComparator(map("exact").as[JsObject])
    else if map.contains("dice") then parseDiceComparator(map("dice").as[JsObject])
    else if map.contains("levenshtein") then parseLevenshteinComparator(map("levenshtein").as[JsObject])
    else if map.contains("jaccard") then parseJaccardComparator(map("jaccard").as[JsObject])
    else if map.contains("levenshteinJaccard") then parseLevenshteinJaccardComparator(map("levenshteinJaccard").as[JsObject])
    else if map.contains("ngram") then parseNGramComparator(map("ngram").as[JsObject])
    else if map.contains("regex") then parseRegexComparator(map("regex").as[JsObject])
    else if map.contains("number") then parseNumberComparator(map("number").as[JsObject])
    else if map.contains("authors") then parseAuthorsComparator(map("authors").as[JsObject])
    else if map.contains("urls") then parseUrlsComparator(map("urls").as[JsObject])
    else if map.contains("doi") then parseDoiComparator(map("doi").as[JsObject])
    else throw new IllegalArgumentException(s"Invalid comparator: $jsonStr")

  /**
   * Parses a single reporter entry from the configuration map.
   *
   * Recognized keys: pipe, json, console, mongoDB (or mongodb) and lucene;
   * each may list "otherFields".
   *
   * @param map JSON map containing one reporter declaration
   * @param jsonStr raw JSON content used in error reporting
   * @return configured reporter with its extra output fields
   * @throws IllegalArgumentException for an unknown key or invalid options
   */
  private def parseConfiguredReporter(map: collection.Map[String, JsValue],
                                      jsonStr: String): ConfiguredReporter =
    if map.contains("pipe") then
      val json = map("pipe").as[JsObject]
      ConfiguredReporter(parsePipeReporter(json), parseOtherFields(json))
    else if map.contains("json") then
      val json = map("json").as[JsObject]
      ConfiguredReporter(parseJsonReporter(json), parseOtherFields(json))
    else if map.contains("console") then
      val json = map("console").as[JsObject]
      ConfiguredReporter(parseConsoleReporter(json), parseOtherFields(json))
    else if map.contains("mongoDB") then
      val json = map("mongoDB").as[JsObject]
      ConfiguredReporter(parseMongoDBReporter(json), parseOtherFields(json))
    else if map.contains("mongodb") then
      val json = map("mongodb").as[JsObject]
      ConfiguredReporter(parseMongoDBReporter(json), parseOtherFields(json))
    else if map.contains("lucene") then
      val json = map("lucene").as[JsObject]
      ConfiguredReporter(parseLuceneReporter(json), parseOtherFields(json))
    else throw new IllegalArgumentException(s"Invalid reporter: $jsonStr")

  /**
   * Creates an {@link ExactComparator} from "fieldName" and "normalize".
   *
   * @param json "exact" configuration block
   * @return configured exact comparator
   * @throws IllegalArgumentException when a key is missing
   */
  private def parseExactComparator(json: JsObject): ExactComparator =
    val map: collection.Map[String, JsValue] = json.value
    new ExactComparator(requiredString(map, "fieldName"), requiredBoolean(map, "normalize"))

  /**
   * Creates a {@link DiceComparator} from "fieldName", "normalize" and
   * "minSimilarity".
   *
   * @param json "dice" configuration block
   * @return configured Dice comparator
   * @throws IllegalArgumentException when a key is missing
   */
  private def parseDiceComparator(json: JsObject): DiceComparator =
    val map: collection.Map[String, JsValue] = json.value
    new DiceComparator(requiredString(map, "fieldName"), requiredBoolean(map, "normalize"),
      requiredDouble(map, "minSimilarity"))

  /**
   * Creates a {@link LevenshteinComparator} from "fieldName", "normalize" and
   * "minSimilarity".
   *
   * @param json "levenshtein" configuration block
   * @return configured Levenshtein comparator
   * @throws IllegalArgumentException when a key is missing
   */
  private def parseLevenshteinComparator(json: JsObject): LevenshteinComparator =
    val map: collection.Map[String, JsValue] = json.value
    new LevenshteinComparator(requiredString(map, "fieldName"), requiredBoolean(map, "normalize"),
      requiredDouble(map, "minSimilarity"))

  /**
   * Creates a {@link JaccardComparator} from "fieldName", "normalize" and
   * "minSimilarity".
   *
   * @param json "jaccard" configuration block
   * @return configured Jaccard comparator
   * @throws IllegalArgumentException when a key is missing
   */
  private def parseJaccardComparator(json: JsObject): JaccardComparator =
    val map: collection.Map[String, JsValue] = json.value
    new JaccardComparator(requiredString(map, "fieldName"), requiredBoolean(map, "normalize"),
      requiredDouble(map, "minSimilarity"))

  /**
   * Creates a {@link LevenshteinJaccardComparator} from "fieldName",
   * "normalize" and "minSimilarity".
   *
   * @param json "levenshteinJaccard" configuration block
   * @return configured combined comparator
   * @throws IllegalArgumentException when a key is missing
   */
  private def parseLevenshteinJaccardComparator(json: JsObject): LevenshteinJaccardComparator =
    val map: collection.Map[String, JsValue] = json.value
    new LevenshteinJaccardComparator(requiredString(map, "fieldName"), requiredBoolean(map, "normalize"),
      requiredDouble(map, "minSimilarity"))

  /**
   * Creates an {@link NGramComparator} from "fieldName", "normalize" and
   * "minSimilarity".
   *
   * @param json "ngram" configuration block
   * @return configured n-gram comparator
   * @throws IllegalArgumentException when a key is missing
   */
  private def parseNGramComparator(json: JsObject): NGramComparator =
    val map: collection.Map[String, JsValue] = json.value
    new NGramComparator(requiredString(map, "fieldName"), requiredBoolean(map, "normalize"),
      requiredDouble(map, "minSimilarity"))

  /**
   * Creates a {@link RegexComparator} from "fieldName", "normalize", "regex"
   * and "compString" (which may be empty); the occurrence separator is
   * always "//@//".
   *
   * @param json "regex" configuration block
   * @return configured regex comparator
   * @throws IllegalArgumentException when a key is missing
   */
  private def parseRegexComparator(json: JsObject): RegexComparator =
    val map: collection.Map[String, JsValue] = json.value
    new RegexComparator(requiredString(map, "fieldName"), requiredBoolean(map, "normalize"),
      requiredString(map, "regex"), requiredString(map, "compString", allowEmpty = true))

  /**
   * Creates a {@link NumberComparator} from "fieldName" and optional "regex"
   * (default "\d+").
   *
   * @param json "number" configuration block
   * @return configured number comparator
   * @throws IllegalArgumentException when "fieldName" is missing
   */
  private def parseNumberComparator(json: JsObject): NumberComparator =
    val map: collection.Map[String, JsValue] = json.value
    new NumberComparator(
      fieldName = requiredString(map, "fieldName"),
      regex = optionalString(map, "regex").getOrElse("\\d+")
    )

  /**
   * Creates an {@link AuthorsComparator} from "fieldName"; the occurrence
   * separator is always "//@//".
   *
   * @param json "authors" configuration block
   * @return configured authors comparator
   * @throws IllegalArgumentException when "fieldName" is missing
   */
  private def parseAuthorsComparator(json: JsObject): AuthorsComparator =
    val map: collection.Map[String, JsValue] = json.value
    new AuthorsComparator(requiredString(map, "fieldName"))

  /**
   * Creates a {@link UrlsComparator} from "fieldName", optional
   * "occSeparator" ("//@//") and optional "followRedirects" (true).
   *
   * @param json "urls" configuration block
   * @return configured URLs comparator
   * @throws IllegalArgumentException when "fieldName" is missing or
   *         "followRedirects" is not a boolean
   */
  private def parseUrlsComparator(json: JsObject): UrlsComparator =
    val map: collection.Map[String, JsValue] = json.value
    new UrlsComparator(
      fieldName = requiredString(map, "fieldName"),
      occSeparator = optionalString(map, "occSeparator").getOrElse(UrlsComparator.DefaultOccSeparator),
      followRedirects = !map.contains("followRedirects") || requiredBoolean(map, "followRedirects")
    )

  /**
   * Creates a {@link DoiComparator} from "fieldName" and optional
   * "occSeparator" ("//@//").
   *
   * @param json "doi" configuration block
   * @return configured DOI comparator
   * @throws IllegalArgumentException when "fieldName" is missing
   */
  private def parseDoiComparator(json: JsObject): DoiComparator =
    val map: collection.Map[String, JsValue] = json.value
    new DoiComparator(
      fieldName = requiredString(map, "fieldName"),
      occSeparator = optionalString(map, "occSeparator").getOrElse("//@//")
    )

  /**
   * Creates a {@link PipeReporter} writing to "file" (truncated; parent
   * directories created) in "encoding", with "putHeader" required and
   * optional "minTrue" (0), "flushResults" (false) and "recordSeparator".
   *
   * @param json "pipe" configuration block
   * @return configured pipe reporter
   * @throws IllegalArgumentException when a key is missing
   * @throws java.io.IOException when the file cannot be created
   */
  private def parsePipeReporter(json: JsObject): PipeReporter =
    val map: collection.Map[String, JsValue] = json.value
    val encoding: String = requiredString(map, "encoding")
    val writer: BufferedWriter = Files.newBufferedWriter(prepareOutputFile(requiredString(map, "file")),
      Charset.forName(encoding), StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)
    val minTrue: Int = map.get("minTrue").flatMap(_.asOpt[Int]).getOrElse(0)
    val flushResults: Boolean = map.get("flushResults").flatMap(_.asOpt[Boolean]).getOrElse(false)
    new PipeReporter(writer, pipeRecordSeparator(map), requiredBoolean(map, "putHeader"), minTrue, flushResults)

  /**
   * Creates a {@link JsonReporter} writing to "file" (truncated; parent
   * directories created) in "encoding", with optional "minTrue" (0),
   * "flushResults" (false) and "prettyPrint" (false).
   *
   * @param json "json" configuration block
   * @return configured JSON reporter
   * @throws IllegalArgumentException when a key is missing
   * @throws java.io.IOException when the file cannot be created
   */
  private def parseJsonReporter(json: JsObject): JsonReporter =
    val map: collection.Map[String, JsValue] = json.value
    val encoding: String = requiredString(map, "encoding")
    val writer: BufferedWriter = Files.newBufferedWriter(prepareOutputFile(requiredString(map, "file")),
      Charset.forName(encoding), StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)
    val minTrue: Int = map.get("minTrue").flatMap(_.asOpt[Int]).getOrElse(0)
    val flushResults: Boolean = map.get("flushResults").flatMap(_.asOpt[Boolean]).getOrElse(false)
    val prettyPrint: Boolean = map.get("prettyPrint").flatMap(_.asOpt[Boolean]).getOrElse(false)
    new JsonReporter(writer, minTrue, flushResults, prettyPrint)

  /**
   * Creates a {@link ConsoleReporter} with optional "minTrue" (0).
   * @param json "console" configuration block
   * @return configured console reporter
   */
  private def parseConsoleReporter(json: JsObject): ConsoleReporter =
    val map: collection.Map[String, JsValue] = json.value
    val minTrue: Int = map.get("minTrue").flatMap(_.asOpt[Int]).getOrElse(0)
    new ConsoleReporter(minTrue)

  /**
   * Resolves and creates the parent directory for an output file.
   *
   * @param fileName output file name
   * @return the file path; its parent directories exist afterwards
   * @throws java.io.IOException when a directory cannot be created
   */
  private def prepareOutputFile(fileName: String): java.nio.file.Path =
    val path = new File(fileName).toPath
    Option(path.getParent).foreach(parent => Files.createDirectories(parent))
    path

  /**
   * Creates a {@link MongoDBReporter} from "database", "collection" and
   * "append" (required) and optional "host", "port", "user", "password",
   * "minTrue" (0) and "flushResults" (false). Connects immediately and drops
   * the collection when "append" is false.
   *
   * @param json "mongoDB" configuration block
   * @return configured MongoDB reporter
   * @throws IllegalArgumentException when a key is missing
   */
  private def parseMongoDBReporter(json: JsObject): MongoDBReporter =
    val map: collection.Map[String, JsValue] = json.value
    new MongoDBReporter(
      database = requiredString(map, "database"),
      collection = requiredString(map, "collection"),
      append = requiredBoolean(map, "append"),
      host = map.get("host").flatMap(_.asOpt[String]),
      port = map.get("port").flatMap(_.asOpt[Int]),
      user = map.get("user").flatMap(_.asOpt[String]),
      password = map.get("password").flatMap(_.asOpt[String]),
      minTrue = map.get("minTrue").flatMap(_.asOpt[Int]).getOrElse(0),
      flushResults = map.get("flushResults").flatMap(_.asOpt[Boolean]).getOrElse(false)
    )

  /**
   * Creates a {@link LuceneReporter} from "index" and "fieldToIndex"
   * (required) and optional "append" (false), field-name mapping (see
   * {@link parseFieldNameMapping}) and "minTrue" (0). Opens the index immediately.
   *
   * @param json "lucene" configuration block
   * @return configured Lucene reporter
   * @throws IllegalArgumentException when a key is missing
   */
  private def parseLuceneReporter(json: JsObject): LuceneReporter =
    val map: collection.Map[String, JsValue] = json.value
    new LuceneReporter(
      index = requiredString(map, "index"),
      fieldToIndex = requiredString(map, "fieldToIndex"),
      append = map.get("append").flatMap(_.asOpt[Boolean]).getOrElse(false),
      fieldNameMapping = parseFieldNameMapping(map),
      minTrue = map.get("minTrue").flatMap(_.asOpt[Int]).getOrElse(0)
    )

  /**
   * Reads a required string field from a JSON object map.
   *
   * @param map JSON object fields
   * @param key field name to read
   * @param allowEmpty whether the empty string is accepted as a valid value
   * @return the string value
   * @throws IllegalArgumentException "Missing '<key>'" when the key is absent,
   *         not a string, or empty (unless allowed)
   */
  private def requiredString(map: collection.Map[String, JsValue],
                             key: String,
                             allowEmpty: Boolean = false): String =
    map.get(key).flatMap(_.asOpt[String]).filter(value => allowEmpty || value.nonEmpty)
      .getOrElse(throw new IllegalArgumentException(s"Missing '$key'"))

  /**
   * Reads an optional string field from a JSON object map.
   *
   * @param map JSON object fields
   * @param key field name to read
   * @return the value when present, a string and non-empty
   */
  private def optionalString(map: collection.Map[String, JsValue],
                             key: String): Option[String] =
    map.get(key).flatMap(_.asOpt[String]).filter(_.nonEmpty)

  /**
   * Reads an optional integer field from a JSON object map.
   *
   * @param map JSON object fields
   * @param key field name to read
   * @return the value when present and an integer
   */
  private def optionalInt(map: collection.Map[String, JsValue],
                          key: String): Option[Int] =
    map.get(key).flatMap(_.asOpt[Int])

  /**
   * Reads an optional string list from a JSON object map.
   *
   * @param map JSON object fields
   * @param key field name to read
   * @return trimmed non-empty values of a JSON array of strings or of a
   *         comma-separated string; None when absent or without values
   */
  private def optionalStringSeq(map: collection.Map[String, JsValue],
                                key: String): Option[Seq[String]] =
    map.get(key).flatMap:
      value =>
        value.asOpt[Seq[String]]
          .orElse(value.asOpt[String].map(splitCommaSeparated))
    .map(_.map(_.trim).filter(_.nonEmpty))
    .filter(_.nonEmpty)

  /**
   * Reads an optional string-to-string map from a JSON object map.
   *
   * @param map JSON object fields
   * @param key field name to read
   * @return the object's entries when present
   * @throws play.api.libs.json.JsResultException when a value is not a string
   */
  private def optionalStringMap(map: collection.Map[String, JsValue],
                                key: String): Option[Map[String, String]] =
    map.get(key).flatMap(_.asOpt[JsObject]).map:
      json =>
        json.value.map:
          case (from, to) => from -> to.as[String]
        .toMap

  /**
   * Parses optional field-name replacement settings for Lucene reporter output.
   *
   * @param map reporter configuration fields
   * @return the object under "fieldNameMapping" (or "fieldMapping", or
   *         "fieldNames"), or an empty map when absent
   */
  private def parseFieldNameMapping(map: collection.Map[String, JsValue]): Map[String, String] =
    optionalStringMap(map, "fieldNameMapping")
      .orElse(optionalStringMap(map, "fieldMapping"))
      .orElse(optionalStringMap(map, "fieldNames"))
      .getOrElse(Map.empty)

  /**
   * Reads a required boolean field from a JSON object map.
   *
   * @param map JSON object fields
   * @param key field name to read
   * @return the boolean value
   * @throws IllegalArgumentException "Missing '<key>'" when absent or not a boolean
   */
  private def requiredBoolean(map: collection.Map[String, JsValue],
                              key: String): Boolean =
    map.get(key).flatMap(_.asOpt[Boolean])
      .getOrElse(throw new IllegalArgumentException(s"Missing '$key'"))

  /**
   * Reads a required numeric field from a JSON object map.
   *
   * @param map JSON object fields
   * @param key field name to read
   * @return the numeric value
   * @throws IllegalArgumentException "Missing '<key>'" when absent or not a number
   */
  private def requiredDouble(map: collection.Map[String, JsValue],
                             key: String): Double =
    map.get(key).flatMap(_.asOpt[Double])
      .getOrElse(throw new IllegalArgumentException(s"Missing '$key'"))

  /**
   * Resolves a valid pipe record separator from reporter configuration.
   *
   * @param map JSON object fields
   * @return "recordSeparator", or a line break when it is absent, empty or "|"
   *         (the field separator)
   */
  private def pipeRecordSeparator(map: collection.Map[String, JsValue]): String =
    map.get("recordSeparator").flatMap(_.asOpt[String]) match
      case Some(separator) if separator.nonEmpty && separator != "|" => separator
      case _ => "\n"

  /**
   * Prepends required report fields while preserving configured fields.
   *
   * @param otherFields additional fields requested by a reporter
   * @return "dbase", "id" and then the other fields, without repetitions
   */
  private[dd] def includeRequiredReportFields(otherFields: Seq[String]): Seq[String] =
    (requiredReportFields ++ otherFields).foldLeft(Vector.empty[String]):
      case (acc, field) if acc.contains(field) => acc
      case (acc, field) => acc :+ field

  /**
   * Parses reporter-specific extra output fields.
   *
   * @param json reporter configuration
   * @return "dbase", "id" and the reporter's "otherFields" (array or
   *         comma-separated string)
   */
  private def parseOtherFields(json: JsObject): Seq[String] =
    includeRequiredReportFields(optionalStringSeq(json.value, "otherFields").getOrElse(Seq.empty))

  /**
   * Loads a schema definition from inline text or an external file.
   *
   * @param schema raw schema option; "file=<path>" reads it from that file
   * @return schema text ready to parse
   * @throws java.io.IOException when the file cannot be read
   */
  private def readSchema(schema: String): String =
    if schema.startsWith("file=") then
      Using(Source.fromFile(schema.substring(5)))(_.mkString.trim).get
    else schema

  /**
   * Parses a positional schema into a map.
   *
   * @param rawSchema "<pos>=<field>" entries separated by commas or line breaks
   * @return schema mapping 0-based column positions to field names
   * @throws IllegalArgumentException for an entry without "=" or with a
   *         non-numeric position
   */
  private def parseSchema(rawSchema: String): Map[Int, String] =
    rawSchema.split(" *[,\n] *").map(_.trim).iterator.filter(_.nonEmpty).map(_.trim).map:
      _.split(" *= *", 2)
    .map:
      case Array(index, field) => index.trim.toInt -> field.trim
      case other => throw IllegalArgumentException(s"Invalid schema entry: ${other.mkString(":")}")
    .toMap

  /**
   * Validates whether a schema contains the fields required by reporters.
   *
   * @param schema input schema
   * @throws IllegalArgumentException naming the missing fields when "dbase"
   *         or "id" is absent
   */
  private def requireSchemaFields(schema: Map[Int, String]): Unit =
    val schemaFields = schema.values.toSet
    val missing = requiredReportFields.filterNot(schemaFields.contains)
    if missing.nonEmpty then
      throw IllegalArgumentException(s"Schema missing required field(s): ${missing.mkString(", ")}")

  /**
   * Parses JSON field expansion settings for MySQL producers.
   *
   * @param map producer configuration fields
   * @return mapping from the inline "jsonFields" object, else from the
   *         "jsonFieldFile" file; None when neither is given
   */
  private def parseJsonFields(map: collection.Map[String, JsValue]): Option[Map[String, Map[String, String]]] =
    map.get("jsonFields").flatMap(_.asOpt[JsObject]).map(parseJsonFieldsObject)
      .orElse(optionalString(map, "jsonFieldFile").map(parseJsonFieldFile))

  /**
   * Parses an inline JSON field mapping object.
   *
   * @param json object of the form {"column": {"jsonKey": "outputField"}}
   * @return per column, map from JSON key to output field
   * @throws play.api.libs.json.JsResultException for a non-object or non-string value
   */
  private def parseJsonFieldsObject(json: JsObject): Map[String, Map[String, String]] =
    json.value.map:
      case (column, value) =>
        val mappings = value.as[JsObject].value.map:
          case (from, to) => from -> to.as[String]
        .toMap
        column -> mappings
    .toMap

  /**
   * Parses a JSON field mapping file.
   *
   * @param fileName mapping file path, one {@code column=jsonField[->newField]} per line
   * @return per column, map from JSON key to output field
   * @throws IllegalArgumentException naming the file and line of an invalid entry
   */
  private def parseJsonFieldFile(fileName: String): Map[String, Map[String, String]] =
    Using(Source.fromFile(fileName)):
      _.getLines().zipWithIndex.foldLeft(Map.empty[String, Map[String, String]]):
        case (map, (line, index)) =>
          parseJsonFieldMappingLine(fileName, line, index + 1) match
            case Some((column, from, to)) =>
              val mappings = map.getOrElse(column, Map.empty) + (from -> to)
              map + (column -> mappings)
            case None => map
    .get

  /**
   * Parses one JSON field-mapping line from a configuration file.
   *
   * @param fileName mapping file path, used in the error message
   * @param line raw line
   * @param lineNumber 1-based line number, used in the error message
   * @return (column, JSON key, output field), or None for a blank line
   * @throws IllegalArgumentException with the file, line and expected format
   */
  private def parseJsonFieldMappingLine(fileName: String,
                                        line: String,
                                        lineNumber: Int): Option[(String, String, String)] =
    Try(MysqlProducer.parseJsonFieldMappingLine(line)).recover:
      case exception: IllegalArgumentException =>
        throw IllegalArgumentException(
          s"Invalid jsonFieldFile entry at $fileName:$lineNumber. Expected '<column>=<json field>[-><output field>]', got: $line",
          exception
        )
    .get

  /**
   * Splits a comma-separated string value.
   *
   * @param value raw comma-separated value
   * @return trimmed non-empty values
   */
  private def splitCommaSeparated(value: String): Seq[String] =
    value.split(" *, *").map(_.trim).filter(_.nonEmpty).toSeq
