package dd.tools

import scala.annotation.tailrec
import scala.io.Source
import scala.util.{Failure, Success, Try, Using}

/**
 * Command-line utility that validates field counts in CSV files.
 *
 * The tool reads the input file lazily, checks whether each non-empty record has
 * the expected number of separated fields, and reports malformed records or
 * encoding-related issues found during the scan. Separators inside quoted
 * values are not counted, and a quoted value may span several lines, as in the
 * files written by SQL2CSV.
 */
object CSVFileChecker:
  /** Usage text, returned as the error message when a required parameter is missing. */
  private val usageMessage: String =
    """usage: CSVFileChecker <options>
      |options:
      |	-csvFile=<path>          Path to the comma separated value file (csv)
      |	-numberOfFields=<num>    Number of fields in each line of the csv file
      |	[-fieldSeparator=<char>] Character indication the field separator. Default value is '|'.
      |	[-encoding=<str>]        The csv character encoding. Default value is 'utf-8'""".stripMargin

  /**
   * Command-line entry point; prints a success message, or the error on
   * standard error. The exit status is always 0.
   *
   * @param args options described in the usage text
   */
  def main(args: Array[String]): Unit =
    run(args) match
      case Success(_) => println("\nChecking process finished successfully!")
      case Failure(exception) => System.err.println(s"Checking error: ${exception.toString}")

  /**
   * Reads the options and checks the file. Problems found in the file are
   * printed, not returned as failures.
   *
   * @param args options described in the usage text
   * @return failure for missing options, a non-numeric or non-positive
   *         field count, or an unreadable file
   */
  private def run(args: Array[String]): Try[Unit] =
    for
      parameters <- parseArgs(args)
      _ <- requireParameters(parameters, "csvFile", "numberOfFields")
      _ = logParameters(parameters)
      _ <- processFile(
        parameters("csvFile"),
        parameters("numberOfFields").toInt,
        parameters.get("fieldSeparator").map(_.trim).flatMap(_.headOption).getOrElse(Tools.DefaultCsvFieldSeparator),
        parameters.getOrElse("encoding", "utf-8")
      )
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
   * Scans the CSV file and prints every record with a wrong number of fields
   * (with the line where it starts), lines that cannot be decoded and a quote
   * left open at the end. Blank lines are skipped; progress is printed every
   * 10,000 lines.
   *
   * @param csvFile CSV file path to inspect
   * @param numberOfFields expected number of fields per record, positive
   * @param fieldSeparator field separator used in the CSV input
   * @param encoding character encoding used to read the input file
   * @return failure for a non-positive field count, an unreadable file or a
   *         decoding error that stops the reader
   */
  private def processFile(csvFile: String,
                          numberOfFields: Int,
                          fieldSeparator: Char,
                          encoding: String): Try[Unit] =
    Using(Source.fromFile(csvFile, encoding)):
      source =>
      require(numberOfFields > 0, "numberOfFields parameter should be a positive number")

      val lines: Iterator[String] = source.getLines()

      /**
       * Checks the number of fields of a complete record.
       *
       * Prints the record when its field count differs from {@code numberOfFields}.
       *
       * @param startLine line where the record starts
       * @param separators number of separators found outside quotes
       */
      def inspectRecord(startLine: Int, separators: Int): Unit =
        val fields: Int = separators + 1
        if fields != numberOfFields then
          println(s"Invalid number of fields. Line[$startLine] Fields:$fields")

      /**
       * Iterates through the remaining input lines. A record whose quoted value
       * holds a line break continues on the next lines.
       *
       * @param curLine current line number in the input iteration
       * @param pending record still open inside quotes: start line and
       *                separators found so far
       */
      @tailrec
      def loop(curLine: Int, pending: Option[(Int, Int)]): Unit =
        if hasNext(lines, curLine) then
          if curLine % 10000 == 0 then println(s"+++$curLine")

          val next: Option[(Int, Int)] =
            Try(lines.next()) match
              case Success(line) =>
                pending match
                  case None if line.trim.isEmpty => None
                  case _ =>
                    val (startLine, separators) = pending.getOrElse((curLine, 0))
                    val (lineSeparators, stillQuoted) = scanLine(line, fieldSeparator, inQuotes = pending.nonEmpty)
                    if stillQuoted then Some((startLine, separators + lineSeparators))
                    else
                      inspectRecord(startLine, separators + lineSeparators)
                      None
              case Failure(exception) =>
                println(s"Possible character encoding error. Line[$curLine] Error:${exception.toString}")
                pending

          loop(curLine + 1, next)
        else
          pending.foreach((startLine, _) => println(s"Unclosed quote. Record starting at line[$startLine]"))

      loop(curLine = 1, pending = None)

  /**
   * Counts the field separators of a line that are outside quoted values.
   *
   * Follows the quoting written by SQL2CSV (RFC 4180): a quote opens or closes
   * a quoted value and two consecutive quotes inside a quoted value are an
   * escaped quote.
   *
   * @param line line to scan
   * @param fieldSeparator field separator
   * @param inQuotes whether the line starts inside a quoted value (continuation
   *                 of the previous line)
   * @return separators found outside quotes, and whether the line ends inside
   *         a quoted value
   */
  private[tools] def scanLine(line: String,
                              fieldSeparator: Char,
                              inQuotes: Boolean): (Int, Boolean) =
    /**
     * Scans the line from a position, tracking the quote state.
     *
     * @param index position of the next character
     * @param separators separators counted so far
     * @param quoted whether the position is inside a quoted value
     * @return separators outside quotes and the quote state at the end of the line
     */
    @tailrec
    def scan(index: Int, separators: Int, quoted: Boolean): (Int, Boolean) =
      if index >= line.length then (separators, quoted)
      else
        val char: Char = line.charAt(index)
        if char == '"' then
          if quoted && index + 1 < line.length && line.charAt(index + 1) == '"' then scan(index + 2, separators, quoted)
          else scan(index + 1, separators, !quoted)
        else if char == fieldSeparator && !quoted then scan(index + 1, separators + 1, quoted)
        else scan(index + 1, separators, quoted)

    scan(0, 0, inQuotes)

  /**
   * Checks whether another input line is available.
   *
   * @param lines remaining lines available in the input source
   * @param curLine current line number, printed with a decoding error
   * @return true when another input line is available, false otherwise
   * @throws Exception the decoding error, after printing it, which stops the check
   */
  private def hasNext(lines: Iterator[String],
                      curLine: Int): Boolean =
    Try(lines.hasNext) match
      case Success(hasMore) => hasMore
      case Failure(exception) =>
        println(s"Stopping the checking process! Possible character encoding error. Line[$curLine] Error:${exception.toString}")
        throw exception
