package dd.tools

import java.io.{BufferedWriter, FileWriter}

import scala.io.Source
import scala.util.{Failure, Success, Try, Using}

import dd.producers.{MySqlProducerConfig, MysqlProducer}

/**
 * Command-line utility that exports SQL query results to JSON.
 *
 * The tool loads the MySQL configuration from command-line parameters, executes
 * the configured SQL query through the shared producer, and serializes the
 * resulting internal documents into a JSON array written to disk.
 */
object SQL2Json:
  /** Usage text, returned as the error message when a required parameter is missing. */
  private val usageMessage: String =
    """Export all SQL result records into a json file
      |usage: SQL2Json <options>
      |options:
      |	-mySqlHost=<host>       MySQL server host address
      |	-mySqlPort=<int>        MySQL server port
      |	[-mySqlUser=<str>]      MySQL database user. Default: read from the credentials file.
      |	[-mySqlPassword=<str>]  MySQL database password. Default: read from the credentials file.
      |	[-credentials=<name>]   Profile of conf/credenciais.txt (or of the file in DEDUP_CREDENTIALS)
      |	                        used when -mySqlUser/-mySqlPassword are absent. Default is 'fiadmin'.
      |	-mySqlDbname=<str>      MySQL database name
      |	-sqlfs=<name1>[,...,<nameN>] Comma-separated SQL statement files to execute sequentially.
      |	                        Results from each file are appended to the same output JSON array during this run.
      |	-outJsonFile=<path>     Path to the output JSON file
      |	[-jsonFieldFile=<path>] Path to a text file with JSON field mappings, one per line, using: <column name>=<json field name>[-><new field name>]
      |	                        For mapped SQL columns, object fields are extracted from the JSON content and emitted with the configured new field names.
      |	                        When <new field name> is omitted, the SQL column name is used as the output field name.
      |	                        Missing JSON fields are ignored. JSON array values are grouped with '//@//'; arrays of non-objects keep the SQL column name.
      |	[-splitDocumentField=<name>] JSON-array field whose occurrences are emitted as separate JSON records.
      |	[-sqlEncoding=<str>]    SQL file character encoding. Default is 'utf-8'""".stripMargin

  /**
   * Command-line entry point; prints a success message or the error (the
   * usage text when an option is missing). The exit status is always 0.
   *
   * @param args options described in the usage text
   */
  def main(args: Array[String]): Unit =
    run(args) match
      case Success(_) => println("MySQL records exported successfully!")
      case Failure(exception) => println(s"Exporting MySQL records failed: ${exception.toString}")

  /**
   * Builds the MySQL configuration from the options (credentials from the
   * options or the credentials file) and exports the records.
   *
   * @param args options described in the usage text
   * @return failure for missing options, unreadable mapping or credentials,
   *         or an export error
   */
  private def run(args: Array[String]): Try[Unit] =
    for
      parameters <- parseArgs(args)
      _ <- requireParameters(parameters, "mySqlHost", "mySqlPort", "mySqlDbname", "sqlfs", "outJsonFile")
      (mySqlUser, mySqlPassword) <- Tools.mySqlCredentials(parameters)
      _ = logParameters(parameters)
      jFields <- parseJsonFieldMapping(parameters.get("jsonFieldFile"))
      sqlFiles <- Tools.parseSqlFileList(parameters("sqlfs"))
      conf = MySqlProducerConfig(
        mySqlHost = parameters("mySqlHost"),
        mySqlPort = parameters("mySqlPort").toInt,
        mySqlDbname = parameters("mySqlDbname"),
        mySqlUser = mySqlUser,
        mySqlPassword = mySqlPassword,
        sqlfs = sqlFiles,
        sqlEncoding = parameters.getOrElse("sqlEncoding", "utf-8"),
        jsonFields = jFields,
        repetitiveFields = None,
        repetitiveSep = None,
        splitDocumentField = parameters.get("splitDocumentField").filter(_.nonEmpty)
      )
      _ <- exportRecords(conf, sqlFiles, parameters("outJsonFile"))
    yield ()

  /**
   * Parses {@code -name=value} and {@code --flag} arguments
   * (see {@link Tools.parseCommandLineArgs}).
   *
   * @param args command-line arguments
   * @return option names mapped to their values (empty for flags)
   */
  private def parseArgs(args: Array[String]): Try[Map[String, String]] =
    Tools.parseCommandLineArgs(args)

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
   * Exports the records of every SQL file of the configuration to a JSON file.
   *
   * @param conf database configuration, including the SQL files
   * @param outJsonFile destination JSON file path (overwritten)
   * @return failure when the database or the file fails
   */
  def exportRecords(conf: MySqlProducerConfig,
                    outJsonFile: String): Try[Unit] =
    exportRecords(conf, conf.sqlfs, outJsonFile)

  /**
   * Exports records selected by multiple SQL files to one JSON array file,
   * one object per line (see {@link Tools.doc2json}). Documents that cannot
   * be converted are reported on standard error and skipped; progress is
   * printed every 1,000 documents.
   *
   * @param conf base database configuration; its SQL files are replaced
   * @param sqlFiles SQL files executed sequentially
   * @param outJsonFile destination JSON file path (overwritten)
   * @return failure when the database or the file fails
   */
  def exportRecords(conf: MySqlProducerConfig,
                    sqlFiles: Seq[String],
                    outJsonFile: String): Try[Unit] =
    Try:
      val writer: BufferedWriter = new BufferedWriter(new FileWriter(outJsonFile))

      writer.write("[")

      var current: Int = 0
      val producer: MysqlProducer = new MysqlProducer(conf.copy(sqlfs = sqlFiles))
      producer.getDocuments.foreach:
        document =>
          if current % 1000 == 0 then println(s"+++$current")
          Try(Tools.doc2json(document)) match
            case Success(json) =>
              if current > 0 then writer.write(",")
              writer.newLine()
              writer.write(json.toString())
            case Failure(exception) =>
              System.err.println(s"Invalid document to json convertion. Document=$document Message=${exception.toString}")
          current += 1

      writer.newLine()
      writer.write("]")
      writer.close()
