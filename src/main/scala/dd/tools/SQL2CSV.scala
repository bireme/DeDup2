package dd.tools

import java.io.{BufferedWriter, FileWriter}

import scala.collection.mutable
import scala.io.Source
import scala.util.{Failure, Success, Try, Using}

import dd.interfaces.Document
import dd.producers.{MySqlProducerConfig, MysqlProducer}
import play.api.libs.json.{JsArray, JsString, JsValue, Json}

/**
 * Command-line utility that exports SQL query results to CSV.
 *
 * The tool loads the MySQL configuration from command-line parameters, executes
 * the configured SQL query through the shared producer, and serializes the
 * resulting internal documents into a CSV file written to disk.
 */
object SQL2CSV:
  /** Usage text, returned as the error message when a required parameter is missing. */
  private val usageMessage: String =
    """Export all SQL result records into a csv file
      |usage: SQL2CSV <options>
      |options:
      |	-mySqlHost=<host>       MySQL server host address
      |	-mySqlPort=<int>        MySQL server port
      |	[-mySqlUser=<str>]      MySQL database user. Default: read from the credentials file.
      |	[-mySqlPassword=<str>]  MySQL database password. Default: read from the credentials file.
      |	[-credentials=<name>]   Profile of conf/credenciais.txt (or of the file in DEDUP_CREDENTIALS)
      |	                        used when -mySqlUser/-mySqlPassword are absent. Default is 'fiadmin'.
      |	-mySqlDbname=<str>      MySQL database name
      |	-sqlfs=<name1>[,...,<nameN>] Comma-separated SQL statement files to execute sequentially.
      |	                        Results from each file are appended to the same output CSV during this run.
      |	-outCsvFile=<path>      Path to the output CSV file
      |	[-fieldSeparator=<char>] Character indicating the field separator. Default value is '|'.
      |	[-jsonFieldFile=<path>] Path to a text file with JSON field mappings, one per line, using: <column name>=<json field name>[-><new field name>]
      |	                        For mapped SQL columns, object fields are extracted from the JSON content and emitted with the configured new field names.
      |	                        When <new field name> is omitted, the SQL column name is used as the output field name.
      |	                        Missing JSON fields are ignored. JSON array values are grouped with '//@//'; arrays of non-objects keep the SQL column name.
      |	[-splitDocumentField=<name>] JSON-array field whose occurrences are emitted as separate CSV records.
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
   * @return failure for missing options, an invalid separator, unreadable
   *         mapping or credentials, or an export error
   */
  def run(args: Array[String]): Try[Unit] =
    for
      parameters <- parseArgs(args)
      _ <- requireParameters(parameters, "mySqlHost", "mySqlPort", "mySqlDbname", "sqlfs", "outCsvFile")
      (mySqlUser, mySqlPassword) <- Tools.mySqlCredentials(parameters)
      _ = logParameters(parameters)
      jFields <- parseJsonFieldMapping(parameters.get("jsonFieldFile"))
      sqlFiles <- Tools.parseSqlFileList(parameters("sqlfs"))
      fieldSeparator <- parseFieldSeparator(parameters.get("fieldSeparator"))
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
      _ <- exportRecords(conf, sqlFiles, parameters("outCsvFile"), fieldSeparator)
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
   * Resolves the CSV field separator option.
   *
   * @param separator optional option value
   * @return the trimmed single character, '|' when absent, or a failure for
   *         any other length
   */
  private def parseFieldSeparator(separator: Option[String]): Try[Char] =
    separator.map(_.trim) match
      case None => Success(Tools.DefaultCsvFieldSeparator)
      case Some(value) if value.length == 1 => Success(value.head)
      case Some(value) => Failure(IllegalArgumentException(s"Invalid fieldSeparator [$value]. Expected a single character."))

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
   * Exports the records of the configuration's SQL files to a "|"-separated
   * CSV file.
   *
   * The CSV header is taken from the first returned document. The query is
   * expected to return the same columns for all rows, as SQL result sets
   * normally do.
   *
   * @param conf database configuration, including the SQL files
   * @param outCsvFile destination CSV file path (overwritten)
   * @return failure when the database or the file fails
   */
  def exportRecords(conf: MySqlProducerConfig,
                    outCsvFile: String): Try[Unit] =
    exportRecords(conf, outCsvFile, Tools.DefaultCsvFieldSeparator)

  /**
   * Exports the records of the configuration's SQL files to a CSV file.
   *
   * @param conf database configuration, including the SQL files
   * @param outCsvFile destination CSV file path (overwritten)
   * @param fieldSeparator CSV field separator
   * @return failure when the database or the file fails
   */
  def exportRecords(conf: MySqlProducerConfig,
                    outCsvFile: String,
                    fieldSeparator: Char): Try[Unit] =
    exportRecords(conf, conf.sqlfs, outCsvFile, fieldSeparator)

  /**
   * Exports records selected by multiple SQL files to one "|"-separated CSV file.
   *
   * @param conf base database configuration; its SQL files are replaced
   * @param sqlFiles SQL files executed sequentially
   * @param outCsvFile destination CSV file path (overwritten)
   * @return failure when the database or the file fails
   */
  def exportRecords(conf: MySqlProducerConfig,
                    sqlFiles: Seq[String],
                    outCsvFile: String): Try[Unit] =
    exportRecords(conf, sqlFiles, outCsvFile, Tools.DefaultCsvFieldSeparator)

  /**
   * Exports records selected by multiple SQL files to one CSV file. The
   * header comes from the first document; later documents are written in
   * that column order, with missing columns empty and extra columns dropped.
   * Documents that cannot be converted are reported on standard error and
   * skipped; progress is printed every 100,000 documents.
   *
   * @param conf base database configuration; its SQL files are replaced
   * @param sqlFiles SQL files executed sequentially
   * @param outCsvFile destination CSV file path (overwritten)
   * @param fieldSeparator CSV field separator
   * @return failure when the database or the file fails
   */
  def exportRecords(conf: MySqlProducerConfig,
                    sqlFiles: Seq[String],
                    outCsvFile: String,
                    fieldSeparator: Char): Try[Unit] =
    Using(new BufferedWriter(new FileWriter(outCsvFile))):
      writer =>
        var header: Vector[String] = Vector.empty
        var current: Int = 0

        val producer = new MysqlProducer(conf.copy(sqlfs = sqlFiles))
        producer.getDocuments.foreach:
          document =>
            if current % 100000 == 0 then println(s"+++$current")

            Try(documentToFields(document)) match
              case Success(fields) =>
                if header.isEmpty then
                  header = fields.map(_._1).toVector
                  writer.write(csvRecord(header, fieldSeparator))
                  writer.newLine()

                val fieldMap = fields.toMap
                val row: String = csvRecord(header.map(column => fieldMap.getOrElse(column, "")), fieldSeparator)
                writer.write(row)
                writer.newLine()

              case Failure(exception) =>
                System.err.println(s"Invalid document to csv conversion. Document=$document Message=${exception.toString}")

            current += 1

  /**
   * Converts the internal document to flat fields while preserving field order.
   *
   * Repeated field names are grouped at the position of their first occurrence,
   * matching the JSON-array behavior previously used by this exporter without
   * losing the SQL result-set column order.
   *
   * @param document exported document
   * @return one (name, text) pair per distinct field name: a single value as
   *         text (JSON values as compact JSON), several values as a JSON array
   */
  private[tools] def documentToFields(document: Document): Seq[(String, String)] =
    val grouped = mutable.LinkedHashMap.empty[String, Vector[JsValue]]
    document.fields.foreach:
      case (key, value) =>
        val current = grouped.getOrElse(key, Vector.empty)
        grouped.update(key, current :+ csvFieldValue(value))

    grouped.toSeq.map:
      case (key, values) =>
        val value =
          values match
            case Seq(single) => stringifyCsvFieldValue(single)
            case many => Json.stringify(JsArray(many))
        key -> value

  /**
   * Converts a field value to JSON: trimmed text that starts with "[" or "{"
   * and parses is kept as JSON, anything else becomes a JSON string.
   *
   * @param value source string value; null is treated as empty
   * @return JSON representation of the value
   */
  private def csvFieldValue(value: String): JsValue =
    val trimmed = Option(value).getOrElse("").trim
    if trimmed.startsWith("[") || trimmed.startsWith("{") then
      Try(Json.parse(trimmed)).getOrElse(JsString(trimmed))
    else JsString(trimmed)

  /**
   * Converts a JSON value to its CSV text representation.
   *
   * @param value JSON value to convert
   * @return the string itself for a JSON string, compact JSON otherwise
   */
  private def stringifyCsvFieldValue(value: JsValue): String =
    value match
      case JsString(text) => text
      case other => Json.stringify(other)

  /**
   * Escapes a value according to RFC 4180 CSV conventions.
   *
   * @param value field value; null is treated as empty
   * @param fieldSeparator CSV field separator
   * @return the value with quotes doubled, enclosed in quotes when it holds
   *         the separator, a quote or a line break
   */
  private[tools] def csvEscape(value: String, fieldSeparator: Char): String =
    val normalized: String = Option(value).getOrElse("")
    val escaped: String = normalized.replace("\"", "\"\"")
    if escaped.exists(ch => ch == fieldSeparator || ch == '"' || ch == '\n' || ch == '\r') then "\"" + escaped + "\""
    else escaped

  /**
   * Formats one CSV record using the configured separator.
   *
   * @param values field values in column order
   * @param fieldSeparator CSV field separator
   * @return escaped values joined by the separator, without line break
   */
  private[tools] def csvRecord(values: Iterable[String], fieldSeparator: Char): String =
    values.map(csvEscape(_, fieldSeparator)).mkString(fieldSeparator.toString)
