package dd.tools

import java.io.{BufferedWriter, FileWriter, StringReader}

import scala.io.Source
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try, Using}

import org.apache.commons.csv.{CSVFormat, CSVParser, CSVRecord}

/**
 * Parts of a periodical reference such as
 * "Rev Saude Publica; 54(2): 10-15, Mar 2020. tab".
 *
 * @param journal journal title
 * @param volume volume number
 * @param issue issue, as written inside the parentheses (may be "2 supl")
 * @param startPage first page
 * @param endPage last page
 * @param month month as written (3 to 9 letters, e.g. "Mar")
 * @param year four-digit year
 * @param notes words after the year, such as "tab" or "ilus"
 */
final case class PeriodicalRef(
                                journal: String,
                                volume: Option[Int],
                                issue: Option[String],
                                startPage: Option[Int],
                                endPage: Option[Int],
                                month: Option[String],
                                year: Option[Int],
                                notes: List[String]
                              )

/**
 * Command-line utility that replaces CSV columns holding periodical
 * references with eight columns: journal, volume, issue, start page, end
 * page, month, year and notes (see {@link PeriodicalRef}).
 */
object SplitRef {
  /** Field separator used when -fieldSeparator is not given. */
  private val DefaultFieldSeparator: Char = '|'

  /** Usage text, returned as the error message when a required parameter is missing. */
  private val usageMessage: String =
    """usage: SplitRef <options>
      |options:
      |	-csvFile=<path>              Path to the input CSV file
      |	-fieldPositions=<n1>[,...]   Zero-based field positions to convert using PeriodicalRef
      |	-outCsvFile=<path>           Path to the output CSV file
      |	[-fieldSeparator=<char>]     Character used as the CSV field separator. Default value is '|'.
      |
      |For each configured position, the original field is replaced by:
      |	journal, volume, issue, startPage, endPage, month, year, notes
      |using the selected field separator in the output CSV.""".stripMargin

  /**
   * Returns the usage text of the utility.
   * @return the option list
   */
  def usage(): String = usageMessage

  /**
   * Command-line entry point; prints a success message, or the error on
   * standard error. The exit status is always 0.
   *
   * @param args options described in the usage text
   */
  def main(args: Array[String]): Unit =
    run(args) match
      case Success(_) => println("References split successfully!")
      case Failure(exception) => System.err.println(s"SplitRef error: ${exception.toString}")

  /**
   * Reads the options and writes the output CSV.
   *
   * @param args options described in the usage text
   * @return failure for missing options, invalid positions or separator, or
   *         an unreadable or unwritable file; invalid lines are only reported
   */
  def run(args: Array[String]): Try[Unit] =
    for
      parameters <- Tools.parseCommandLineArgs(args)
      _ <- requireParameters(parameters, "csvFile", "fieldPositions", "outCsvFile")
      positions <- parseFieldPositions(parameters("fieldPositions"))
      fieldSeparator <- parseFieldSeparator(parameters.get("fieldSeparator"))
      _ <- splitCsv(parameters("csvFile"), positions, parameters("outCsvFile"), fieldSeparator)
    yield ()

  /**
   * Parses a periodical reference. Two forms are accepted: "Journal, 2020"
   * (journal and year only) and
   * "Journal; vol(issue): start-end, Month year. notes", where every part
   * after the ";" is optional. Pages may use "-" or "–".
   *
   * @param input reference text
   * @return the parsed reference, or an error message (in Portuguese) when
   *         the text matches neither form
   * @throws NumberFormatException for a number too large for an Int
   */
  def parseRef(input: String): Either[String, PeriodicalRef] =
    val JournalYearOnlyPattern =
      raw"""^\s*
           |(.+?)                             # periódico
           |\s*,\s*
           |(\d{4})                           # ano
           |\s*\.?
           |\s*$$
           |""".stripMargin.replaceAll("""\s+#.*""", "").replaceAll("\n", "").r

    val ReferencePattern =
      raw"""^\s*
           |([^;]+?)                         # periódico
           |\s*;
           |\s*(\d+)?                        # volume
           |\s*(?:\(([^)]+)\))?              # número
           |\s*(?::\s*(\d+)(?:\s*[-–]\s*(\d+))?)? # páginas
           |\s*(?:,\s*)?
           |\s*(?:([A-Za-z]{3,9})\.?\s*)?    # mês
           |(\d{4})?                         # ano
           |\s*\.?
           |\s*(.*?)                         # notas: tab, ilus etc.
           |\s*$$
           |""".stripMargin.replaceAll("""\s+#.*""", "").replaceAll("\n", "").r

    /**
     * Converts an optional regex group to an integer.
     * @param value group text; null when the group did not match
     * @return the number, or None for a missing or empty group
     */
    def optionalInt(value: String): Option[Int] =
      Option(value).filter(_.nonEmpty).map(_.toInt)

    input match
      case JournalYearOnlyPattern(journal, year) =>
        Right(
          PeriodicalRef(
            journal = journal.trim,
            volume = None,
            issue = None,
            startPage = None,
            endPage = None,
            month = None,
            year = optionalInt(year),
            notes = Nil
          )
        )

      case ReferencePattern(
        journal,
        volume,
        issue,
        startPage,
        endPage,
        month,
        year,
        notes
      ) =>
        Right(
          PeriodicalRef(
            journal = journal.trim,
            volume = optionalInt(volume),
            issue = Option(issue).map(_.trim).filter(_.nonEmpty),
            startPage = optionalInt(startPage),
            endPage = optionalInt(endPage),
            month = Option(month).map(_.trim).filter(_.nonEmpty),
            year = optionalInt(year),
            notes = Option(notes)
              .toList
              .flatMap(_.split("""[\s,;]+"""))
              .map(_.trim)
              .filter(_.nonEmpty)
          )
        )

      case _ =>
        Left(s"Referência bibliográfica inválida: '$input'")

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
   * Parses the comma-separated column positions to split.
   *
   * @param value option text, e.g. "3,5"
   * @return the 0-based positions, or a failure for an empty list, a
   *         non-numeric or a negative position
   */
  private def parseFieldPositions(value: String): Try[Set[Int]] =
    Try:
      val positions = value
        .split(",")
        .toSeq
        .map(_.trim)
        .filter(_.nonEmpty)
        .map(_.toInt)

      require(positions.nonEmpty, "fieldPositions must contain at least one position")
      require(positions.forall(_ >= 0), "fieldPositions must contain only zero-based non-negative positions")
      positions.toSet

  /**
   * Resolves the field separator option.
   *
   * @param separator optional option value
   * @return the single character, '|' when absent or blank, or a failure for
   *         a longer value
   */
  private def parseFieldSeparator(separator: Option[String]): Try[Char] =
    separator.map(_.trim).filter(_.nonEmpty) match
      case None => Success(DefaultFieldSeparator)
      case Some(value) if value.length == 1 => Success(value.head)
      case Some(value) => Failure(IllegalArgumentException(s"Invalid fieldSeparator [$value]. Expected a single character."))

  /**
   * Converts every line of the input file. A line that cannot be parsed, or
   * whose reference is invalid, is reported on standard error and left out
   * of the output.
   *
   * @param csvFile input CSV file
   * @param fieldPositions 0-based columns holding references
   * @param outCsvFile output CSV file (overwritten)
   * @param fieldSeparator separator of input and output columns
   * @return failure when a file cannot be opened, read or written
   */
  private def splitCsv(csvFile: String,
                       fieldPositions: Set[Int],
                       outCsvFile: String,
                       fieldSeparator: Char): Try[Unit] =
    Using.Manager:
      use =>
        val source = use(Source.fromFile(csvFile))
        val writer = use(new BufferedWriter(new FileWriter(outCsvFile)))

        source.getLines().zipWithIndex.foreach:
          case (line, index) =>
            val lineNumber = index + 1
            processLine(line, lineNumber, fieldPositions, fieldSeparator) match
              case Success(fields) =>
                // Input fields are parsed without quoting, so they are written back verbatim.
                writer.write(fields.mkString(fieldSeparator.toString))
                writer.newLine()
              case Failure(exception) =>
                System.err.println(s"Invalid CSV record $lineNumber: $line")
                System.err.println(s"Message: ${exception.getMessage}")

  /**
   * Parses one line and splits its reference columns.
   *
   * @param line input line
   * @param lineNumber 1-based line number, used in error messages
   * @param fieldPositions 0-based columns holding references
   * @param fieldSeparator column separator
   * @return output columns, or the failure of parsing or splitting
   */
  private def processLine(line: String,
                          lineNumber: Int,
                          fieldPositions: Set[Int],
                          fieldSeparator: Char): Try[Seq[String]] =
    for
      record <- parseLine(line, lineNumber, fieldSeparator)
      fields <- splitRecord(record, fieldPositions)
    yield fields

  /**
   * Parses one line into columns, without quote handling and with values
   * trimmed.
   *
   * @param line input line
   * @param lineNumber 1-based line number, used in error messages
   * @param fieldSeparator column separator
   * @return the record, or a failure for an empty line
   */
  private def parseLine(line: String,
                        lineNumber: Int,
                        fieldSeparator: Char): Try[CSVRecord] =
    Using(CSVParser.builder()
      .setFormat(CSVFormat.Builder.create().setDelimiter(fieldSeparator).setQuote(null).setTrim(true).get())
      .setReader(new StringReader(line))
      .get()):
      parser =>
        parser.getRecords.asScala.headOption
          .getOrElse(throw IllegalArgumentException(s"Empty CSV record at line $lineNumber"))

  /**
   * Replaces each reference column with its eight parts; other columns are
   * kept.
   *
   * @param record parsed input line
   * @param fieldPositions 0-based columns holding references
   * @return output columns, or a failure naming the column of an invalid reference
   */
  private def splitRecord(record: CSVRecord,
                          fieldPositions: Set[Int]): Try[Seq[String]] =
    Try:
      record.asScala.toSeq.zipWithIndex.flatMap:
        case (value, index) if fieldPositions.contains(index) =>
          parseRef(value) match
            case Right(periodicalRef) => periodicalRefFields(periodicalRef)
            case Left(error) => throw IllegalArgumentException(s"$error at field $index")
        case (value, _) => Seq(value)

  /**
   * Converts a reference into its eight output columns.
   *
   * @param ref parsed reference
   * @return journal, volume, issue, start page, end page, month, year and
   *         notes (joined by spaces); absent parts are empty
   */
  private def periodicalRefFields(ref: PeriodicalRef): Seq[String] =
    Seq(
      ref.journal,
      ref.volume.map(_.toString).getOrElse(""),
      ref.issue.getOrElse(""),
      ref.startPage.map(_.toString).getOrElse(""),
      ref.endPage.map(_.toString).getOrElse(""),
      ref.month.getOrElse(""),
      ref.year.map(_.toString).getOrElse(""),
      ref.notes.mkString(" ")
    )
}
