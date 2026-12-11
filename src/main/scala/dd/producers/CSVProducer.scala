package dd.producers

import java.io.{Reader, StringReader}
import java.nio.charset.Charset
import java.nio.file.{Files, InvalidPathException, Path}

import scala.annotation.tailrec
import scala.jdk.CollectionConverters.IteratorHasAsScala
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
 * internal `Document` model while skipping malformed entries with diagnostic
 * messages.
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
  /**
   * Parses the CSV lazily (values trimmed, empty lines ignored, header
   * skipped when {@code hasHeader}). Records that do not fit the schema are
   * reported on standard error and skipped; an error opening the source is
   * reported and yields no documents. The parser is closed after the last
   * record.
   *
   * @return lazy iterator of one document per valid record
   */
  override def getDocuments: Iterator[Document] =
    Try:
      val formatBuilder: CSVFormat.Builder = CSVFormat.Builder.create().setDelimiter(fieldSeparator).setTrim(true)
        .setSkipHeaderRecord(hasHeader).setIgnoreEmptyLines(true)
      val reader: Reader = csvReader(csv)
      val parser: CSVParser = CSVParser.builder().setFormat(formatBuilder.get()).setReader(reader).get()
      val records: Iterator[CSVRecord] =
        if hasHeader then parser.iterator().asScala.drop(1)
        else parser.iterator().asScala

      getDocumentsLazy(parser, schema, records)
    match
      case Success(list) => list.iterator
      case Failure(exception: Throwable) =>
        Console.err.println(s"CSVProducer/getDocuments/${exception.getMessage}")
        Iterator.empty

  /**
   * Opens a reader from a CSV file path when the input names an existing
   * regular file; otherwise treats the input as inline CSV content.
   *
   * @param csvInput CSV file path or direct CSV content
   * @return reader for the selected CSV source
   */
  private def csvReader(csvInput: String): Reader =
    val inputPath: Option[Path] =
      try Some(Path.of(csvInput))
      catch case _: InvalidPathException => None

    inputPath match
      case Some(path) if Files.isRegularFile(path) =>
        Files.newBufferedReader(path, Charset.forName(csvFileEncoding))
      case _ =>
        StringReader(csvInput)

  /**
   * Builds the lazy list of documents, closing the parser after the last one.
   *
   * @param parser CSV parser that provides the records
   * @param schema mapping between positions and field names
   * @param iterator remaining CSV records to transform
   * @return lazy list of the valid documents
   */
  private def getDocumentsLazy(parser: CSVParser,
                               schema: Map[Int,String],
                               iterator: Iterator[CSVRecord]): LazyList[Document] =
    nextDocument(schema, iterator) match
      case Some(document) =>
        document #:: getDocumentsLazy(parser, schema, iterator)
      case None =>
        closeParser(parser)
        LazyList.empty

  /**
   * Reads the next valid document from the CSV iterator, skipping (and
   * reporting on standard error) the records that cannot be converted.
   *
   * @param schema mapping between positions and field names
   * @param iterator remaining CSV records to transform
   * @return next converted document, or None at the end of the input
   */
  @tailrec
  private def nextDocument(schema: Map[Int, String],
                           iterator: Iterator[CSVRecord]): Option[Document] =
    if !iterator.hasNext then None
    else
      buildDocument(schema, iterator.next()) match
        case Success(doc) => Some(doc)
        case Failure(exception) =>
          Console.err.println(s"CSVProducer/getDocumentsLazy/${exception.getMessage}")
          nextDocument(schema, iterator)

  /**
   * Converts a CSV record into a document with the schema fields in column
   * order. Columns absent from the schema are ignored.
   *
   * @param schema mapping between 0-based positions and field names
   * @param record CSV record currently being processed
   * @return the document, or a failure when a schema position exceeds the
   *         number of columns of the record
   */
  private def buildDocument(schema: Map[Int, String],
                            record: CSVRecord): Try[Document] =
    Try:
      val recSize: Int = record.size()
      val fields: Seq[(String, String)] = schema.toSeq.sortBy(_._1).map:
        case (pos, field) =>
          require(pos < recSize,
            s"Invalid position. Record size=$recSize Position=$pos. Please, compare the schema position field with cvs number of fields.")
          field -> record.get(pos)
      Document(fields)

  /**
   * Closes the CSV parser once the lazy stream has been fully consumed,
   * ignoring close errors.
   *
   * @param parser parser of the current input
   */
  private def closeParser(parser: CSVParser): Unit =
    Using(parser)(_.close())
