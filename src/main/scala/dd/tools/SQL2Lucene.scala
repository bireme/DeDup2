package dd.tools

import scala.io.Source
import scala.util.{Failure, Success, Try, Using}

import dd.NGAnalyzer
import dd.interfaces.{DocsProducer, Document}
import dd.producers.{MySqlProducerConfig, MysqlProducer}

/**
 * Command-line utility that converts SQL query results into a Lucene index.
 *
 * The tool follows the SQL connection and JSON-field handling used by
 * `SQL2Json`, and applies the Lucene indexing flow used by `CSV2Lucene`.
 */
object SQL2Lucene:

  /** Usage text, returned as the error message when a required parameter is missing. */
  private val usageMessage: String =
    """usage: SQL2Lucene <options>
      |options:
      |	-mySqlHost=<host>       MySQL server host address
      |	[-mySqlUser=<str>]      MySQL database user. Default: read from the credentials file.
      |	[-mySqlPassword=<str>]  MySQL database password. Default: read from the credentials file.
      |	[-credentials=<name>]   Profile of conf/credenciais.txt (or of the file in DEDUP_CREDENTIALS)
      |	                        used when -mySqlUser/-mySqlPassword are absent. Default is 'fiadmin'.
      |	-mySqlDbname=<str>      MySQL database name
      |	-sqlfs=<name1>[,...,<nameN>] Comma-separated SQL statement files to execute sequentially.
      |	                        Results from each file are appended to the same Lucene index during this run.
      |	-index=<path>           Path to the index to be created
      |	-fieldToIndex=<name>     Name of the field to be indexed
      |	[-mySqlPort=<int>]      MySQL server port. Default is 3306.
      |	[-importFields=(<fieldName>,...,<fieldName>|file=<path>)] Fields that will be written to the Lucene documents.
      |	                         If absent, all fields returned by the SQL statements will be written.
      |	[-jsonFieldFile=<path>] Path to a text file with JSON field mappings, one per line, using: <column name>=<json field name>[-><new field name>]
      |	                        For mapped SQL columns, object fields are extracted from the JSON content and emitted with the configured new field names.
      |	                        When <new field name> is omitted, the SQL column name is used as the output field name.
      |	                        Missing JSON fields are ignored. JSON array values are grouped with '//@//'; arrays of non-objects keep the SQL column name.
      |	[-splitDocumentField=<name>] JSON-array field whose occurrences are emitted as separate Lucene documents.
      |	[-sqlEncoding=<str>]    SQL file character encoding. Default is 'utf-8'
      |	[-repetitiveField=<name>[,<name>,...,<name>]] Fields split into multiple documents when repetitiveSep is found.
      |	                        Default is 'title'. Only plain-text columns are split: columns mapped
      |	                        in -jsonFieldFile are expanded by their JSON rules (see -splitDocumentField).
      |	[-repetitiveSep=<str>]  Separator used by repetitiveField. Default is '//@//'.
      |
      |aliases:
      |	-host, -port, -user, -pswd and -dbnm are accepted as aliases for the corresponding MySQL options.
      |	-sqls and -sqlf are accepted as aliases for -sqlfs.""".stripMargin

  /**
   * Command-line entry point; prints a success message or the error (the
   * usage text when an option is missing) on standard error. The exit
   * status is always 0.
   *
   * @param args options described in the usage text (legacy aliases accepted)
   */
  def main(args: Array[String]): Unit =
    run(args) match
      case Success(_) => println("Indexing finished successfully!")
      case Failure(exception) => Console.err.println(s"Indexing SQL records failed: ${exception.getMessage}")

  /**
   * Builds the MySQL configuration from the options and recreates the index.
   * The port defaults to 3306; repetitive fields default to "title" with
   * separator "//@//".
   *
   * @param args options described in the usage text
   * @return failure for missing options, invalid files or field lists, a
   *         field to index absent from importFields, or an indexing error
   */
  private def run(args: Array[String]): Try[Unit] =
    for
      rawParameters <- parseArgs(args)
      parameters = normalizeAliases(rawParameters)
      _ <- requireParameters(parameters, "mySqlHost", "mySqlDbname", "sqlfs", "index", "fieldToIndex")
      (mySqlUser, mySqlPassword) <- Tools.mySqlCredentials(parameters)
      _ = logParameters(parameters)
      jsonFields <- parseJsonFieldMapping(parameters.get("jsonFieldFile"))
      sqlFiles <- Tools.parseSqlFileList(parameters("sqlfs"))
      importFields <- parseImportFieldsParameter(parameters.get("importFields"))
      fieldToIndex = parameters("fieldToIndex")
      _ <- validateFieldToIndex(importFields, fieldToIndex)
      repetitiveFields = parseRepetitiveFields(parameters.get("repetitiveField"))
      repetitiveSep = parameters.get("repetitiveSep").orElse(repetitiveFields.map(_ => MysqlProducer.DefaultRepetitiveSep))
      splitDocumentField = parameters.get("splitDocumentField").filter(_.nonEmpty)
      conf = MySqlProducerConfig(
        mySqlHost = parameters("mySqlHost"),
        mySqlPort = parameters.getOrElse("mySqlPort", "3306").toInt,
        mySqlDbname = parameters("mySqlDbname"),
        mySqlUser = mySqlUser,
        mySqlPassword = mySqlPassword,
        sqlfs = sqlFiles,
        sqlEncoding = parameters.getOrElse("sqlEncoding", "utf-8"),
        jsonFields = jsonFields,
        repetitiveFields = repetitiveFields,
        repetitiveSep = repetitiveSep,
        splitDocumentField = splitDocumentField
      )
      _ <- indexRecords(conf, parameters("index"), fieldToIndex, importFields)
    yield ()

  /**
   * Parses {@code -name=value} and {@code --flag} arguments
   * (see {@link Tools.parseCommandLineArgs}).
   *
   * @param args command-line arguments
   * @return option names mapped to their values (empty for flags)
   */
  private def parseArgs(args: Array[String]): Try[Map[String, String]] = {
    Tools.parseCommandLineArgs(args)
  }

  /**
   * Normalizes legacy MySQL2Lucene option names (host, port, user, pswd,
   * dbnm, sqls, sqlf) to the current SQL tool names.
   *
   * @param parameters parsed command-line parameter map
   * @return parameter map with aliases copied to their canonical names; a
   *         canonical option already given wins over its alias
   */
  private def normalizeAliases(parameters: Map[String, String]): Map[String, String] =
    Seq(
      "host" -> "mySqlHost",
      "port" -> "mySqlPort",
      "user" -> "mySqlUser",
      "pswd" -> "mySqlPassword",
      "dbnm" -> "mySqlDbname",
      "sqls" -> "sqlfs",
      "sqlf" -> "sqlfs"
    ).foldLeft(parameters):
      case (map, (alias, canonical)) =>
        if map.contains(canonical) then map
        else map.get(alias).map(value => map + (canonical -> value)).getOrElse(map)

  /**
   * Checks that every required option was given.
   *
   * @param parameters parsed command-line options
   * @param required option names that must be present
   * @return failure carrying the usage text when an option is missing
   */
  private def requireParameters(parameters: Map[String, String],
                                required: String*): Try[Unit] =
    if required.forall(parameters.contains) then Success(())
    else Failure(IllegalArgumentException(usageMessage))

  /**
   * Prints the options to standard output, one per line, with passwords
   * masked (see {@link Tools.loggableParameter}).
   *
   * @param parameters parsed command-line options
   */
  private def logParameters(parameters: Map[String, String]): Unit =
    println("Parameters:")
    parameters.foreach((name, value) => println(s"\t$name=${Tools.loggableParameter(name, value)}"))
    println()

  /**
   * Reads the JSON field mapping file: one {@code column=jsonField[->newField]}
   * per line (see {@link MysqlProducer.parseJsonFieldMappingLine}), blank
   * lines ignored.
   *
   * @param jsonFieldFile optional path of the mapping file
   * @return per column, map from JSON key to output field; None without a
   *         file; failure for an unreadable file or an invalid line
   */
  private def parseJsonFieldMapping(jsonFieldFile: Option[String]): Try[Option[Map[String, Map[String, String]]]] =
    jsonFieldFile.fold[Try[Option[Map[String, Map[String, String]]]]](Success(None)):
      jFile =>
        Using(Source.fromFile(jFile)):
          _.getLines().foldLeft(Map.empty[String, Map[String, String]]):
            case (map, line) =>
              MysqlProducer.parseJsonFieldMappingLine(line) match
                case Some((colName, jsonName, newJsonName)) =>
                  val jsonMapping = map.getOrElse(colName, Map.empty) + (jsonName -> newJsonName)
                  map + (colName -> jsonMapping)
                case None => map
        .map(Some(_))

  /**
   * Loads the import field list from inline text or an external file.
   *
   * @param importFields raw option; "file=<path>" reads the list from that file
   * @return field list text, or a failure when the file cannot be read
   */
  private def readImportFields(importFields: String): Try[String] =
    if importFields.startsWith("file=") then
      Using(Source.fromFile(importFields.substring(5)))(_.mkString.trim)
    else Success(importFields)

  /**
   * Parses the optional importFields parameter into a field name set.
   *
   * @param importFields raw importFields option
   * @return the selected field names, None when all fields should be imported,
   *         or a failure for an unreadable file or an empty list
   */
  private def parseImportFieldsParameter(importFields: Option[String]): Try[Option[Set[String]]] =
    importFields.fold[Try[Option[Set[String]]]](Success(None)):
      raw =>
        for
          content <- readImportFields(raw.trim)
          fields <- parseImportFields(content)
        yield Some(fields)

  /**
   * Parses importFields content into a field name set.
   *
   * @param importFieldsContent names separated by commas or line breaks
   * @return the trimmed names, or a failure when there is none
   */
  private def parseImportFields(importFieldsContent: String): Try[Set[String]] =
    Try:
      val fields = importFieldsContent
        .split("\\s*(,|\r?\n\r?)\\s*")
        .iterator
        .map(_.trim)
        .filter(_.nonEmpty)
        .toSet

      if fields.isEmpty then
        throw IllegalArgumentException("Parameter importFields must contain at least one field name.")
      fields

  /**
   * Validates that the selected index field is included in importFields when it is configured.
   *
   * @param importFields optional field names selected for export
   * @param fieldToIndex field requested for Lucene text indexing
   * @return failure when importFields is given and lacks {@code fieldToIndex}
   */
  private def validateFieldToIndex(importFields: Option[Set[String]],
                                   fieldToIndex: String): Try[Unit] =
    importFields match
      case Some(selectedFields) if !selectedFields.contains(fieldToIndex) =>
        Failure(IllegalArgumentException(s"Field to index [$fieldToIndex] is not present in importFields."))
      case _ => Success(())

  /**
   * Indexes records selected by the configured SQL files into one Lucene index,
   * recreated with an {@link NGAnalyzer} (see {@link Tools.createLuceneIndex}).
   *
   * @param conf database configuration, including the SQL files
   * @param index index destination path
   * @param fieldToIndex document field indexed for similarity searches
   * @param importFields optional field names allowed in Lucene documents
   * @return failure when the database or the index fails
   */
  private def indexRecords(conf: MySqlProducerConfig,
                           index: String,
                           fieldToIndex: String,
                           importFields: Option[Set[String]]): Try[Unit] =
    print(s"Indexing ${conf.sqlf} ...")
    val producer: DocsProducer = filterProducer(new MysqlProducer(conf), importFields)
    val result: Try[Unit] = Tools.createLuceneIndex(producer, index, fieldToIndex, new NGAnalyzer())

    println(" OK")
    result

  /**
   * Parses the comma-separated list of repetitive fields.
   *
   * @param repetitiveField raw option; {@link MysqlProducer.DefaultRepetitiveField} when absent
   * @return the field names (always defined)
   */
  private def parseRepetitiveFields(repetitiveField: Option[String]): Option[Set[String]] =
    Some(repetitiveField.getOrElse(MysqlProducer.DefaultRepetitiveField).trim.split(" *, *").toSet)

  /**
   * Wraps a producer so only importFields-selected fields are written to Lucene.
   *
   * @param producer original SQL-backed producer
   * @param importFields optional field names allowed by importFields
   * @return producer that emits filtered documents when importFields is configured
   */
  private def filterProducer(producer: DocsProducer,
                             importFields: Option[Set[String]]): DocsProducer =
    importFields match
      case Some(selectedFields) =>
        new DocsProducer:
          /**
           * Returns the source documents restricted to the import fields.
           * @return lazy iterator of the filtered documents
           */
          override def getDocuments: Iterator[Document] =
            producer.getDocuments.map:
              document =>
                Document(document.fields.filter(field => selectedFields.contains(field._1)))
      case None => producer
