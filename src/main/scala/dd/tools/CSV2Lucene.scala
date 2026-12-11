package dd.tools

import scala.io.Source
import scala.util.{Failure, Success, Try, Using}

import dd.NGAnalyzer
import dd.producers.CSVProducer

/**
 * Command-line utility that converts CSV input into a Lucene index.
 *
 * The tool parses the indexing parameters, loads the CSV schema from inline
 * text or file, and streams the resulting documents into a freshly created
 * Lucene index using the shared analyzer configuration.
 */
object CSV2Lucene:
  /** Usage text, returned as the error message when a required parameter is missing. */
  private val usageMessage: String =
    """usage: CSV2Lucene <options>
      |options:
      |	-csvFile=<path> Path to the comma separated value file (csv)
      |	-index=<path> Path to the index to be created
      |	-schema=(<pos>=<fieldName>,...,<pos>=<fieldName>|file=<path>) Associate the csv field position (start with 0)
      |		with the Lucene document field name. If the parameter starts with file= then the corresponding schema file path will be used.
      |	-fieldToIndex=<name> Name of the field to be indexed
      |	[-fieldSeparator=<char>] Character indication the field separator. Default value is '|'.
      |	[-encoding=<str>] The csv character encoding. Default value is 'utf-8'
      |	[--hasHeader] If present indicates the csv file has header.""".stripMargin

  /**
   * Command-line entry point; prints a success message or the error (the
   * usage text when an option is missing). The exit status is always 0.
   *
   * @param args options described in the usage text
   */
  def main(args: Array[String]): Unit =
    run(args) match
      case Success(_) => println("Indexing finished successfully!")
      case Failure(exception) => Console.err.println(exception.getMessage)

  /**
   * Indexes a CSV file: reads the schema, checks that {@code fieldToIndex} is
   * one of its fields and recreates the index with an {@link NGAnalyzer}.
   *
   * @param args options described in the usage text
   * @return failure for missing options, an invalid schema, a field to index
   *         absent from the schema or an indexing error
   */
  def run(args: Array[String]): Try[Unit] =
    for
      parameters <- parseArgs(args)
      _ <- requireParameters(parameters, "csvFile", "index", "schema", "fieldToIndex")
      _ = logParameters(parameters)
      schemaContent <- readSchema(parameters("schema").trim)
      schemaMap <- parseSchema(schemaContent)
      fieldToIndex = parameters("fieldToIndex")
      _ <- if schemaMap.values.exists(_ == fieldToIndex) then Success(())
           else Failure(IllegalArgumentException(s"Field to index [$fieldToIndex] is not present in the schema file."))
      producer = new CSVProducer(
        parameters("csvFile"),
        schemaMap,
        parameters.contains("hasHeader"),
        parameters.get("fieldSeparator").flatMap(_.headOption).getOrElse(Tools.DefaultCsvFieldSeparator),
        parameters.getOrElse("encoding", "utf-8")
      )
      _ = println("Indexing ...")
      _ <- Tools.createLuceneIndex(producer, parameters("index"), fieldToIndex, new NGAnalyzer())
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
   * Prints the options to standard output, one per line (values as given).
   *
   * @param parameters parsed command-line options
   */
  private def logParameters(parameters: Map[String, String]): Unit =
    println("Parameters:")
    parameters.foreach(param => println(s"\t${param._1}=${param._2}"))
    println()

  /**
   * Loads the schema definition from inline text or, for "file=<path>", from
   * that file.
   *
   * @param schema raw schema option
   * @return schema text, or a failure when the file cannot be read
   */
  private def readSchema(schema: String): Try[String] =
    if schema.startsWith("file=") then
      Using(Source.fromFile(schema.substring(5)))(_.mkString.trim)
    else Success(schema)

  /**
   * Parses "<pos>=<fieldName>" entries separated by commas or line breaks.
   *
   * @param schemaContent schema text
   * @return field name by 0-based CSV column, or a failure for an entry
   *         without "=" or with a non-numeric position
   */
  private def parseSchema(schemaContent: String): Try[Map[Int, String]] =
    Try:
      schemaContent.split("\\s*(,|\r?\n\r?)\\s*").iterator.filter(_.nonEmpty).map(_.split(" *= *", 2)).map:
        case Array(index, field) => index.toInt -> field
        case other => throw IllegalArgumentException(s"Invalid schema entry: ${other.mkString("=")}")
      .toMap
