package dd.reporters

import java.time.Instant
import java.util.Date

import scala.collection.mutable
import scala.jdk.CollectionConverters.BufferHasAsJava
import scala.util.{Failure, Success, Try}

import com.mongodb.client.model.InsertManyOptions
import com.mongodb.client.{MongoClient, MongoClients, MongoCollection, MongoDatabase}
import dd.interfaces.{CompResult, Document, Reporter, SimilarityStatus}
import org.bson

/**
 * Reporter that stores comparison results in a MongoDB collection.
 *
 * The reporter converts each document comparison into a BSON document, buffers
 * the generated records in memory, and flushes them in batches to MongoDB for
 * more efficient persistence.
 *
 * @param database MongoDB database name
 * @param collection collection that receives the report documents
 * @param append true to keep the existing documents, false to drop the
 *               collection when the reporter is created
 * @param host MongoDB host, default "localhost"; may include ":port"
 * @param port MongoDB port, default 27017
 * @param user user name; credentials are used only together with the password
 * @param password password
 * @param minTrue minimum number of {@code yes} results for a pair to be stored
 * @param flushResults true to insert every pair immediately instead of in
 *                     batches of 100
 */
class MongoDBReporter(database: String,
                      collection: String,
                      append: Boolean,
                      host: Option[String] = None,
                      port: Option[Int] = None,
                      user: Option[String] = None,
                      password: Option[String] = None,
                      minTrue: Int = 0,
                      flushResults: Boolean = false) extends Reporter:
  private val usrPswStr: String = user.flatMap:
    usr => password.map(psw => s"$usr:$psw@")
  .getOrElse("")
  private val mongoHost: String = host.getOrElse("localhost")
  private val mongoAddress: String =
    if mongoHost.contains(":") && port.isEmpty then mongoHost
    else s"$mongoHost:${port.getOrElse(27017)}"
  private val mongoUri: String = s"mongodb://$usrPswStr$mongoAddress"
  private val mongoClient: MongoClient = MongoClients.create(mongoUri)
  private val dbase: MongoDatabase = mongoClient.getDatabase(database)
  private val coll: MongoCollection[bson.Document] =
    if append then dbase.getCollection(collection)
    else
      val coll1: MongoCollection[bson.Document] = dbase.getCollection(collection)
      coll1.drop()
      dbase.getCollection(collection)
  private val buffer: mutable.Buffer[bson.Document] = mutable.Buffer[bson.Document]()

  /**
   * Buffers the pair as one BSON document when it has at least
   * {@code minTrue} similar results, inserting the batch when it is full.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @param otherFields extra fields stored as "<field>_1" and "<field>_2"
   *                    (first value only)
   * @param results comparator results of the pair, one sub-document per field
   * @return failure when a batch insert fails
   */
  override def writeResults(originalDoc: Document,
                            currentDoc: Document,
                            otherFields: Seq[String],
                            results: Seq[CompResult]): Try[Unit] =
    if MongoDBReporter.shouldWriteResults(results, minTrue) then
      val document = buildReportDocument(originalDoc, currentDoc, otherFields, results)
      insertDoc(document, buffer, coll)
    else Success(())

  /**
   * Inserts the pending documents and closes the client, even when the
   * insert fails.
   * @return the insert failure (with the close failure suppressed), or the
   *         close failure
   */
  override def close(): Try[Unit] =
    val flushed = flushBuffer(buffer, coll)
    val closed = Try(mongoClient.close())

    flushed match
      case Success(_) => closed
      case Failure(exception) =>
        closed.recover:
          case closeException => exception.addSuppressed(closeException)
        Failure(exception)

  /**
   * Adds the document to the current batch and inserts the batch when
   * {@code flushResults} is set or the batch reaches {@code maxSize}.
   *
   * @param doc report document to add
   * @param buffer pending documents
   * @param coll MongoDB collection that receives the buffered documents
   * @param maxSize batch size that triggers the insert
   * @return failure when the insert fails
   */
  private def insertDoc(doc: bson.Document,
                        buffer: mutable.Buffer[bson.Document],
                        coll: MongoCollection[bson.Document],
                        maxSize: Int = 100): Try[Unit] =
    Try:
      buffer.addOne(doc)
    .flatMap:
      _ => Option.when(flushResults || buffer.size >= maxSize)(flushBuffer(buffer, coll)).getOrElse(Success(()))

  /**
   * Inserts the pending documents (unordered insert) and empties the buffer.
   * The buffer is kept when the insert fails.
   *
   * @param buffer pending documents
   * @param coll MongoDB collection that receives the buffered documents
   * @return failure when the insert fails
   */
  private def flushBuffer(buffer: mutable.Buffer[bson.Document],
                          coll: MongoCollection[bson.Document]): Try[Unit] =
    Try:
      if buffer.nonEmpty then
        coll.insertMany(buffer.asJava, new InsertManyOptions().ordered(false))
        buffer.clear()

  /**
   * Builds the BSON document persisted for a comparison result set.
   *
   * @param originalDoc source document used in the comparison
   * @param currentDoc candidate document being evaluated
   * @param otherFields additional field names included in the output
   * @param results comparison results produced for the document pair
   * @return document with "<field>_1"/"<field>_2" keys followed by one
   *         sub-document per result keyed by its field name (a later result
   *         for the same field replaces an earlier one) and by "_metadata",
   *         whose "entryDate" is the current date and time
   */
  private def buildReportDocument(originalDoc: Document,
                                  currentDoc: Document,
                                  otherFields: Seq[String],
                                  results: Seq[CompResult]): bson.Document =
    val baseFields = otherFields.flatMap:
      field =>
        Seq(
          s"${field}_1" -> getFieldValue(originalDoc, field),
          s"${field}_2" -> getFieldValue(currentDoc, field)
        )

    val resultFields = results.map(MongoDBReporter.resultFieldFor)
    val metadataField = MongoDBReporter.metadataFieldFor(Date.from(Instant.now()))
    (baseFields ++ resultFields :+ metadataField).foldLeft(new bson.Document()):
      case (doc, (key, value)) => doc.append(key, value)

  /**
   * Returns the first value of a field; repeated values are not joined, unlike
   * the other reporters.
   *
   * @param document document that provides the field value
   * @param fieldName field to read
   * @return first value, or an empty string when absent
   */
  private def getFieldValue(document: Document,
                            fieldName: String): String =
    document.fields.collectFirst:
      case (`fieldName`, value) => value
    .getOrElse("")

/** Report document building shared by {@link MongoDBReporter} and its tests. */
private[reporters] object MongoDBReporter:
  /**
   * Checks whether a comparison result set satisfies the reporter threshold.
   *
   * @param results comparison results produced for the current document pair
   * @param minTrue minimum number of {@code yes} results required
   * @return true when the pair has at least {@code minTrue} {@code yes} results
   */
  def shouldWriteResults(results: Seq[CompResult], minTrue: Int): Boolean =
    results.count(_.isSimilar == SimilarityStatus.yes) >= minTrue

  /**
   * Builds the metadata sub-document of a report document.
   *
   * @param entryDate date and time the report document is created
   * @return the key "_metadata" and a sub-document whose "entryDate" is
   *         stored as a BSON date
   */
  def metadataFieldFor(entryDate: Date): (String, bson.Document) =
    "_metadata" -> new bson.Document("entryDate", entryDate)

  /**
   * Converts a single comparison result into the nested BSON format persisted by
   * the MongoDB reporter.
   *
   * @param result comparison result currently being serialized
   * @return the result's field name and a sub-document with name, both raw
   *         and compared values (empty when absent), similarity and isSimilar
   */
  def resultFieldFor(result: CompResult): (String, bson.Document) =
    result.fieldName -> new bson.Document()
      .append("name", result.name)
      .append("originalField", result.originalField)
      .append("currentField", result.currentField)
      .append("originalFieldOther", result.originalFieldOther.getOrElse(""))
      .append("currentFieldOther", result.currentFieldOther.getOrElse(""))
      .append("similarity", result.similarity)
      .append("isSimilar", ReporterSimilarityStatus.displayValue(result))
