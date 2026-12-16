package dd.producers

import java.io.{BufferedReader, StringReader}
import java.nio.charset.Charset
import java.nio.file.{Files, InvalidPathException, Path}

import scala.annotation.tailrec
import scala.collection.mutable
import scala.jdk.CollectionConverters.ListHasAsScala
import scala.util.{Failure, Success, Try, Using}

import dd.interfaces.{DocsProducer, Document}
import dd.tools.Tools
import org.apache.commons.csv.{CSVFormat, CSVParser, CSVRecord}

/**
 * CSV-backed document producer used by the processing pipeline.
 *
 * The producer accepts either the path to an existing CSV file or a string
 * containing CSV data directly. It streams CSV records lazily, applies the
 * configured positional schema, and converts each valid record into the
 * internal `Document` model. An invalid record (a malformed quote, an
 * unclosed quote or fewer columns than the schema needs) is reported on
 * standard error with its line number and skipped; reading goes on with the
 * next record.
 *
 * @param csv CSV file path or direct CSV content
 * @param schema mapping between CSV column positions and document field names
 * @param hasHeader true when the first CSV record contains column names
 * @param fieldSeparator character used to separate CSV fields (default '|')
 * @param csvFileEncoding character encoding used when `csv` is a file path
 */
class CSVProducer(csv: String,
                  schema: Map[Int,String],
                  hasHeader: Boolean,
                  fieldSeparator: Char = Tools.DefaultCsvFieldSeparator,
                  csvFileEncoding: String = "utf-8") extends DocsProducer:
  /** Format used to parse each record: RFC 4180 quotes, trimmed values. */
  private val format: CSVFormat = CSVFormat.Builder.create().setDelimiter(fieldSeparator).setTrim(true).get()

  /** Fields of the schema in column order. */
  private val orderedSchema: Seq[(Int, String)] = schema.toSeq.sortBy(_._1)

  /**
   * Reads the CSV lazily (values trimmed, blank lines ignored, header skipped
   * when {@code hasHeader}). Invalid records are reported on standard error
   * with their line number and skipped. An error opening the source is
   * reported and yields no documents. The reader is closed after the last
   * record.
   *
   * @return lazy iterator of one document per valid record
   */
  override def getDocuments: Iterator[Document] =
    Try(csvReader(csv)) match
      case Success(reader) =>
        val records: Iterator[CSVProducer.RawRecord] =
          CSVProducer.RecordReader(reader, fieldSeparator, CSVProducer.reportSkipped)
        val dataRecords = if hasHeader then records.drop(1) else records
        dataRecords.flatMap(record => buildDocument(record).toOption)
      case Failure(exception) =>
        Console.err.println(s"CSVProducer/getDocuments/${exception.getMessage}")
        Iterator.empty

  /**
   * Opens a reader from a CSV file path when the input names an existing
   * regular file; otherwise treats the input as inline CSV content.
   *
   * @param csvInput CSV file path or direct CSV content
   * @return reader for the selected CSV source
   */
  private def csvReader(csvInput: String): BufferedReader =
    val inputPath: Option[Path] =
      try Some(Path.of(csvInput))
      catch case _: InvalidPathException => None

    inputPath match
      case Some(path) if Files.isRegularFile(path) =>
        Files.newBufferedReader(path, Charset.forName(csvFileEncoding))
      case _ =>
        BufferedReader(StringReader(csvInput))

  /**
   * Parses one raw record and converts it into a document with the schema
   * fields in column order. Columns absent from the schema are ignored.
   *
   * @param record raw record text and its first line number
   * @return the document, or a failure (already reported) when the record is
   *         malformed or has fewer columns than a schema position needs
   */
  private def buildDocument(record: CSVProducer.RawRecord): Try[Document] =
    Try:
      val values: CSVRecord = Using.resource(CSVParser.parse(record.text, format)):
        parser =>
          parser.getRecords.asScala.headOption.getOrElse(throw IllegalArgumentException("empty record"))
      val recSize: Int = values.size()
      val fields: Seq[(String, String)] = orderedSchema.map:
        case (pos, field) =>
          require(pos < recSize,
            s"Invalid position. Record size=$recSize Position=$pos. Please, compare the schema position field with cvs number of fields.")
          field -> values.get(pos)
      Document(fields)
    .recoverWith:
      case exception =>
        CSVProducer.reportSkipped(record.line, Option(exception.getMessage).getOrElse(exception.toString))
        Failure(exception)

/** Record splitting and error reporting shared by every CSVProducer. */
object CSVProducer:
  /**
   * Maximum number of lines of one record. A quote left open longer than this
   * is reported as unclosed, and reading restarts at the line after the one
   * where the record began.
   */
  private[producers] val MaxRecordLines: Int = 1000

  /**
   * One record before parsing.
   *
   * @param line 1-based number of the line where the record begins
   * @param text record text; the lines of a multi-line record are joined by '\n'
   */
  private[producers] final case class RawRecord(line: Long, text: String)

  /**
   * Reports a skipped record on standard error.
   *
   * @param line 1-based number of the line where the record begins
   * @param reason why the record was skipped
   */
  private[producers] def reportSkipped(line: Long, reason: String): Unit =
    Console.err.println(s"CSVProducer: line $line skipped: $reason")

  /**
   * Splits a CSV stream into raw records, one per line except when a quoted
   * value holds line breaks. A field is quoted only when its first character
   * is a quote, as in the parser; inside it a doubled quote is an escaped
   * quote and a single one closes the value. Blank lines between records are
   * ignored. A record whose quote is not closed within {@link MaxRecordLines}
   * lines, or before the end of the input, is reported and only its first
   * line is dropped. The reader is closed at the end of the input.
   *
   * @param reader source of the lines
   * @param fieldSeparator CSV field separator
   * @param report called with the line number and the reason of each skipped record
   */
  private[producers] final class RecordReader(reader: BufferedReader,
                                              fieldSeparator: Char,
                                              report: (Long, String) => Unit) extends Iterator[RawRecord]:
    /** Lines read ahead and given back after an unclosed quote. */
    private val pending: mutable.ArrayDeque[(Long, String)] = mutable.ArrayDeque.empty
    private var lineNumber: Long = 0L
    private var closed: Boolean = false
    private var nextRecord: Option[RawRecord] = None

    override def hasNext: Boolean =
      if nextRecord.isEmpty && !closed then
        nextRecord = readRecord()
        if nextRecord.isEmpty then close()
      nextRecord.isDefined

    override def next(): RawRecord =
      if !hasNext then throw java.util.NoSuchElementException("no more CSV records")
      val record = nextRecord.get
      nextRecord = None
      record

    /** Closes the reader once, ignoring close errors. */
    private def close(): Unit =
      closed = true
      Try(reader.close())

    /** @return the next line and its number, given-back lines first */
    private def nextLine(): Option[(Long, String)] =
      if pending.nonEmpty then Some(pending.removeHead())
      else
        Option(reader.readLine()).map:
          line =>
            lineNumber += 1
            lineNumber -> line

    /** @return the next non-blank record, or None at the end of the input */
    @tailrec
    private def readRecord(): Option[RawRecord] =
      nextLine() match
        case None => None
        case Some((_, line)) if line.trim.isEmpty => readRecord()
        case Some(first @ (startLine, line)) =>
          val lines: mutable.ArrayBuffer[(Long, String)] = mutable.ArrayBuffer(first)
          var inQuotes: Boolean = endsInsideQuotes(line, startInQuotes = false)
          var more: Option[(Long, String)] = None
          while inQuotes && lines.size < MaxRecordLines && { more = nextLine(); more.isDefined } do
            lines += more.get
            inQuotes = endsInsideQuotes(more.get._2, startInQuotes = true)

          if !inQuotes then Some(RawRecord(startLine, lines.map(_._2).mkString("\n")))
          else
            report(startLine, "unclosed quote")
            pending.prependAll(lines.drop(1))
            readRecord()

    /**
     * Follows the quotes of one line.
     *
     * @param line line text, without the line break
     * @param startInQuotes whether the line continues a quoted value
     * @return whether a quoted value is still open at the end of the line
     */
    private def endsInsideQuotes(line: String, startInQuotes: Boolean): Boolean =
      var inQuotes: Boolean = startInQuotes
      var fieldStart: Boolean = !startInQuotes
      var index: Int = 0
      while index < line.length do
        val char: Char = line.charAt(index)
        if inQuotes then
          if char == '"' then
            if index + 1 < line.length && line.charAt(index + 1) == '"' then index += 1
            else inQuotes = false
        else if char == fieldSeparator then fieldStart = true
        else
          if char == '"' && fieldStart then inQuotes = true
          fieldStart = false
        index += 1
      inQuotes
