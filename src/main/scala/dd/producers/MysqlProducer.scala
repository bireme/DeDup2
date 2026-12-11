package dd.producers

import java.nio.charset.{CharsetDecoder, CodingErrorAction}
import java.sql.{Connection, DriverManager, ResultSet, ResultSetMetaData, Statement}
import java.util.regex.Pattern

import scala.io.{BufferedSource, Codec, Source}
import scala.util.{Failure, Success, Try}

import dd.interfaces.{DocsProducer, Document}
import play.api.libs.json.{JsArray, JsObject, JsString, JsValue, Json}

/**
 * Immutable configuration used by the MySQL-backed document producer.
 *
 * The configuration groups connection details, SQL source settings, and the
 * optional mappings needed to expand JSON and repetitive fields into the
 * internal document representation produced by the pipeline.
 *
 * @param mySqlHost MySQL server host
 * @param mySqlPort MySQL server port
 * @param mySqlDbname database name
 * @param mySqlUser user name
 * @param mySqlPassword password
 * @param sqlfs SQL files, each holding one query; executed in order and their
 *              rows concatenated
 * @param sqlEncoding encoding of the SQL files: "iso8859-1", anything else is UTF-8
 * @param jsonFields per column label, map from JSON path to output field name,
 *                   for columns holding JSON (see {@link MysqlProducer.getJsonSeq})
 * @param repetitiveFields column labels whose content holds several occurrences;
 *                         each occurrence gives a separate document
 * @param repetitiveSep literal separator of the occurrences; required with
 *                      {@code repetitiveFields}
 * @param splitDocumentField optional name of a JSON-array field whose elements
 *                           must become separate documents. Other JSON arrays
 *                           remain grouped with `//@//`.
 */
case class MySqlProducerConfig(mySqlHost: String,
                               mySqlPort: Int,
                               mySqlDbname: String,
                               mySqlUser: String,
                               mySqlPassword: String,
                               sqlfs: Seq[String],
                               sqlEncoding: String,
                               jsonFields: Option[Map[String, Map[String, String]]],
                               repetitiveFields: Option[Set[String]],
                               repetitiveSep: Option[String],
                               splitDocumentField: Option[String] = None):
  require(mySqlHost.trim.nonEmpty)
  require(mySqlPort > 0)
  require(mySqlDbname.trim.nonEmpty)
  require(sqlfs.nonEmpty)
  require(sqlfs.forall(_.trim.nonEmpty))
  require(sqlEncoding.trim.nonEmpty)
  require(repetitiveFields.isEmpty || repetitiveSep.isDefined)

  /**
   * Returns the SQL files in the form of the {@code sqlfs} command-line option.
   * @return file paths joined with ","
   */
  def sqlf: String = sqlfs.mkString(",")

/**
 * Companion object for `MysqlProducer`.
 *
 * It contains shared type aliases, constants, and helper methods used to parse
 * JSON field mappings and expand SQL row values into document field variants.
 */
object MysqlProducer:
  private[producers] type FieldEntries = Seq[(String, String)]
  private[producers] type FieldVariants = Seq[FieldEntries]
  private val JsonArrayValueSeparator: String = "//@//"

  /**
   * Repetitive field used when none is configured, by both SQL2Lucene
   * (-repetitiveField) and the "mysql" producer of the .cfg files
   * (repetitiveFields), so the index and the checked documents are split
   * the same way. Only plain-text columns are split: a column mapped in
   * jsonFields is expanded by its JSON rules instead.
   */
  private[dd] val DefaultRepetitiveField: String = "title"

  /** Separator of the repetitive field occurrences when none is configured. */
  private[dd] val DefaultRepetitiveSep: String = "//@//"
  private val MysqlStreamingFetchSize: Int = Integer.MIN_VALUE

  /**
   * Splits the content of a repetitive field into its occurrences.
   *
   * The separator is literal text, not a regular expression, so separators
   * such as "|" or "." split only where they occur. Empty occurrences are
   * dropped; content without any occurrence gives one empty value, as for a
   * field that is not repetitive. Fields that are not repetitive are returned
   * whole.
   *
   * @param fieldName logical field name associated with the current value
   * @param content raw column content to split
   * @param repetitiveFields field names configured as repetitive
   * @param repetitiveSep separator used to split repetitive fields
   * @return the field values
   */
  private[dd] def splitRepetitive(fieldName: String,
                                  content: String,
                                  repetitiveFields: Option[Set[String]],
                                  repetitiveSep: Option[String]): Seq[String] =
    (repetitiveFields, repetitiveSep) match
      case (Some(fields), Some(sep)) if sep.nonEmpty && fields.contains(fieldName) =>
        val occurrences: Seq[String] = content.split(Pattern.quote(sep), -1).toSeq.filter(_.nonEmpty)
        if occurrences.isEmpty then Seq("") else occurrences
      case _ => Seq(content)

  /**
   * Parses one jsonFieldFile mapping line.
   *
   * A mapping can be written as `column=jsonField->newField` or as
   * `column=jsonField`. When the output field is omitted, the SQL column name is
   * used as the output field name.
   *
   * @param line raw mapping line
   * @return (column, JSON path, output field), or None for blank lines
   * @throws IllegalArgumentException when the line has no "=" or an empty part
   */
  private[dd] def parseJsonFieldMappingLine(line: String): Option[(String, String, String)] =
    val trimmed = line.trim
    if trimmed.isEmpty then None
    else
      val parts = trimmed.split(" *= *", 2)
      if parts.length != 2 || parts.exists(_.trim.isEmpty) then
        throw IllegalArgumentException(line)

      val column = parts(0).trim
      val mapping = parts(1).split(" *-> *", 2).map(_.trim)
      if mapping.isEmpty || mapping.head.isEmpty then
        throw IllegalArgumentException(line)

      val outputField =
        if mapping.length == 2 && mapping(1).nonEmpty then mapping(1)
        else column

      Some((column, mapping.head, outputField))

  /**
   * Extracts the configured JSON values from a column value. An object gives
   * its mapped paths; an array of objects gives each mapped path with the
   * values of all elements joined (see {@link extractJsonArrayFields}), or one
   * variant per element for {@code splitDocumentField}; a string is kept as
   * JSON text. Content that is not valid JSON is kept as is under the column
   * name, and blank content gives an empty value.
   *
   * @param jsonStr column content
   * @param jsonFieldName column label, used for values that cannot be expanded
   * @param jsonFields map from JSON path to output field name
   * @param splitDocumentField field whose JSON-array elements are emitted as
   *                           separate document variants instead of being joined
   * @return field variants (one per document to emit), or a failure for JSON
   *         numbers, booleans or null
   */
  private[producers] def getJsonSeq(jsonStr: String,
                                    jsonFieldName: String,
                                    jsonFields: Map[String, String],
                                    splitDocumentField: Option[String] = None): Try[FieldVariants]=
    Try:
      jsonStr.trim match
        case "" => Seq(Seq(jsonFieldName -> ""))
        case jstr =>
          Try(Json.parse(jstr)).map:
            case arr: JsArray =>
              if splitDocumentField.contains(jsonFieldName) then
                extractJsonArrayFieldVariants(arr, jsonFieldName, jsonFields)
              else Seq(extractJsonArrayFields(arr, jsonFieldName, jsonFields))
            case obj: JsObject =>
              Seq(extractJsonObjectFields(obj, jsonFields))
            case str: JsString =>
              Seq(Seq(jsonFieldName -> str.toString()))
            case other =>
              throw new IllegalArgumentException(other.toString())
          .getOrElse(Seq(Seq(jsonFieldName -> jstr)))

  /**
   * Extracts configured top-level keys from a JSON object. Keys that are
   * absent or whose value is not a string are skipped.
   *
   * @param obj parsed JSON object used as the extraction source
   * @param jsonFields mapping between JSON keys and output field names
   * @return (output field, value) entries
   */
  private def extractJsonObjectFields(obj: JsObject,
                                      jsonFields: Map[String, String]): FieldEntries =
    jsonFields.toSeq.flatMap:
      case (path, newName) => (obj \ path).asOpt[String].map(newName -> _)

  /**
   * Extracts and groups configured JSON array values.
   *
   * Object arrays are extracted using the configured mappings and grouped by
   * output field name. Arrays of non-objects are grouped under the SQL column
   * name because there is no object field path to extract.
   *
   * @param arr parsed JSON array used as the extraction source
   * @param jsonFieldName name assigned to values that cannot be expanded
   * @param jsonFields mapping between JSON paths and output field names
   * @return grouped field entries extracted from the JSON array
   */
  private def extractJsonArrayFields(arr: JsArray,
                                     jsonFieldName: String,
                                     jsonFields: Map[String, String]): FieldEntries =
    val seq: Seq[JsValue] = arr.value.toSeq
    seq.headOption match
      case Some(_: JsObject) =>
        val entries: Seq[FieldEntries] = seq.collect:
          case obj: JsObject => extractJsonObjectFields(obj, jsonFields)
        entries.flatten.groupMap(_._1)(_._2).toSeq.map:
          case (field, values) => field -> joinJsonArrayValues(values)
      case Some(_) =>
        Seq(jsonFieldName -> joinJsonArrayValues(seq.map(_.toString())))
      case None =>
        Seq(jsonFieldName -> "")

  /**
   * Expands a JSON array into one document variant per element.
   *
   * This is used only for the field named by `splitDocumentField`; all other
   * JSON arrays use the grouped representation produced by
   * `extractJsonArrayFields`.
   *
   * @param arr JSON array of the column
   * @param jsonFieldName column label, used for arrays of non-objects
   * @param jsonFields map from JSON key to output field name
   * @return one variant per element (objects mapped with {@code jsonFields},
   *         other values as JSON text), or one empty value for an empty array
   */
  private def extractJsonArrayFieldVariants(arr: JsArray,
                                            jsonFieldName: String,
                                            jsonFields: Map[String, String]): FieldVariants =
    arr.value.toSeq match
      case values if values.headOption.exists(_.isInstanceOf[JsObject]) =>
        values.collect:
          case obj: JsObject => extractJsonObjectFields(obj, jsonFields)
      case values if values.nonEmpty =>
        values.map(value => Seq(jsonFieldName -> value.toString()))
      case _ => Seq(Seq(jsonFieldName -> ""))

  /**
   * Joins the non-blank values of an array, trimmed and sorted ignoring case,
   * so the same set of values always gives the same text.
   *
   * @param values values extracted from the JSON array
   * @return values joined with "//@//"
   */
  private def joinJsonArrayValues(values: Seq[String]): String =
    values.map(_.trim).filter(_.nonEmpty).sortBy(_.toLowerCase(java.util.Locale.ROOT)).mkString(JsonArrayValueSeparator)

/**
 * Database-backed document producer that streams rows from MySQL.
 *
 * The producer executes the configured SQL query, converts each result row into
 * one or more internal documents, and expands JSON or repetitive fields when
 * the corresponding configuration options are present.
 *
 * @param conf MySQL connection, SQL source, encoding, JSON field, and
 *             repetitive field settings used by this producer
 */
class MysqlProducer(conf: MySqlProducerConfig) extends DocsProducer:
  import MysqlProducer.{FieldEntries, FieldVariants}

  val url = s"jdbc:mysql://${conf.mySqlHost.trim}:${conf.mySqlPort}/${conf.mySqlDbname.trim}?useTimezone=true&serverTimezone=UTC&useSSL=false"
  private val codec: Codec = conf.sqlEncoding.toLowerCase(java.util.Locale.ROOT) match
    case "iso8859-1" => scala.io.Codec.ISO8859
    case _           => scala.io.Codec.UTF8
  private val codAction: CodingErrorAction = CodingErrorAction.REPLACE
  /**
   * Creates a decoder of the SQL file encoding that replaces malformed input
   * instead of failing.
   * @return a new decoder
   */
  private def decoder: CharsetDecoder = codec.decoder.onMalformedInput(codAction)

  /**
   * Runs the SQL files one after the other and streams their rows. Each file
   * opens its own read-only connection only when the previous file's rows
   * have been consumed.
   *
   * @return lazy iterator of the documents of every file
   */
  override def getDocuments: Iterator[Document] =
    conf.sqlfs.iterator.flatMap(documentsFromSqlFile)

  /**
   * Opens a read-only connection, executes the query of one SQL file with
   * row streaming (forward only, MySQL streaming fetch size) and converts
   * the rows lazily.
   *
   * @param sqlFile SQL file whose query will be executed
   * @return lazy iterator of the documents of the file
   * @throws java.sql.SQLException when the connection or the query fails
   */
  private def documentsFromSqlFile(sqlFile: String): Iterator[Document] =
    val con: Connection = DriverManager.getConnection(url, conf.mySqlUser, conf.mySqlPassword)
    con.setReadOnly(true)
    val statement: Statement = con.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)
    statement.setFetchSize(MysqlProducer.MysqlStreamingFetchSize)
    val reader: BufferedSource = Source.fromFile(sqlFile)(using Codec(decoder))
    val content: String =
      // Line breaks are kept so that "#" and "--" comments end at their own line.
      try reader.getLines().mkString("\n")
      finally reader.close()

    print(s"Executing query file: $sqlFile ... ")
    val rs: ResultSet = statement.executeQuery(content)
    println("OK")

    getDocuments(rs, statement, con, Seq.empty).iterator

  /**
   * Streams the documents of the result set. A row may give several
   * documents, which are emitted before the next row is read; a row that
   * cannot be converted is reported on standard error and skipped. The result
   * set, statement and connection are closed after the last row.
   *
   * @param rs result set being streamed
   * @param statement statement that produced the result set
   * @param con database connection to close when the result set is exhausted
   * @param previous documents of the current row not emitted yet
   * @return lazy list of the remaining documents
   */
  private def getDocuments(rs: ResultSet,
                           statement: Statement,
                           con: Connection,
                           previous: Seq[Document]): LazyList[Document] = {
    previous match
      case head +: tail => head #:: getDocuments(rs, statement, con, tail)
      case _ =>
        if rs.next() then
          parseRecord(rs, conf.jsonFields, conf.repetitiveFields, conf.repetitiveSep, conf.splitDocumentField) match
            case Success(doc +: tail) => doc #:: getDocuments(rs, statement, con, tail)
            case Success(_) => getDocuments(rs, statement, con, Seq.empty)
            case Failure(exception) =>
              //exception.printStackTrace()
              Console.err.println(s"MysqlProducer/getDocuments/${exception.getMessage}")
              getDocuments(rs, statement, con, previous)
              /*con.close()
              LazyList.empty*/
        else
          rs.close()
          statement.close()
          con.close()
          LazyList.empty
  }

  /**
   * Converts the current row into documents: the cartesian product of the
   * variants of every column, so a row with two repetitive occurrences gives
   * two documents. Fields keep the column order.
   *
   * @param rs result set positioned at the current database row
   * @param jsonFields per column label, map from JSON key to output field name
   * @param repetitiveFields column labels split into occurrences
   * @param repetitiveSep literal separator of the occurrences
   * @param splitDocumentField JSON-array field expanded into one document per occurrence
   * @return documents of the row, or the failure of a column
   */
  private def parseRecord(rs: ResultSet,
                          jsonFields: Option[Map[String, Map[String, String]]],
                          repetitiveFields: Option[Set[String]],
                          repetitiveSep: Option[String],
                          splitDocumentField: Option[String]): Try[Seq[Document]] = {
    for
      fieldVariants <- fieldNames(rs).flatMap:
        _.foldLeft(Try(Seq(Seq.empty[(String, String)]))):
          case (acc, (column, fieldName)) =>
            for
              current <- acc
              values <- extractFieldValues(rs, column, fieldName, jsonFields, repetitiveFields, repetitiveSep, splitDocumentField)
            yield combineFieldVariants(current, values)
    yield fieldVariants.map(fields => Document(fields))
  }

  /**
   * Resolves the database column names for the current result set.
   *
   * @param rs result set positioned at the current database row
   * @return (1-based column index, column label) pairs; the label honors SQL aliases
   */
  private def fieldNames(rs: ResultSet): Try[Seq[(Int, String)]] =
    Try:
      val meta: ResultSetMetaData = rs.getMetaData
      (1 to meta.getColumnCount).map(column => column -> meta.getColumnLabel(column))

  /**
   * Extracts the values associated with the current database column.
   *
   * @param rs result set positioned at the current database row
   * @param column database column index
   * @param fieldName logical field name associated with the column
   * @param jsonFields mapping used to expand JSON fields
   * @param repetitiveFields field names configured as repetitive
   * @param repetitiveSep separator used to split repetitive fields
   * @param splitDocumentField JSON-array field expanded into separate document variants
   * @return variants of the trimmed column value: JSON expansion when the
   *         column is in {@code jsonFields}, otherwise one variant per
   *         repetitive occurrence; SQL NULL gives an empty value
   */
  private def extractFieldValues(rs: ResultSet,
                                 column: Int,
                                 fieldName: String,
                                 jsonFields: Option[Map[String, Map[String, String]]],
                                 repetitiveFields: Option[Set[String]],
                                 repetitiveSep: Option[String],
                                 splitDocumentField: Option[String]): Try[FieldVariants] = {
    Option(rs.getString(column)).map(_.trim)
      .map:
        content =>
          jsonFields.flatMap(_.get(fieldName))
            .map(MysqlProducer.getJsonSeq(content, fieldName, _, splitDocumentField))
            .getOrElse(Success(MysqlProducer.splitRepetitive(fieldName, content, repetitiveFields, repetitiveSep).map(value => Seq(fieldName -> value))))
      .getOrElse(Success(Seq(Seq(fieldName -> ""))))
  }


  /**
   * Combines the current document variants with the variants emitted by a field.
   *
   * @param documents document variants accumulated so far
   * @param fieldVariants variants emitted by the current field; none counts as one
   *                      empty variant, so the row is not lost
   * @return every accumulated variant extended with every field variant
   */
  private def combineFieldVariants(documents: Seq[FieldEntries],
                                   fieldVariants: FieldVariants): Seq[FieldEntries] =
    val variants = if fieldVariants.isEmpty then Seq(Seq.empty) else fieldVariants
    for
      document <- documents
      fields <- variants
    yield document ++ fields
