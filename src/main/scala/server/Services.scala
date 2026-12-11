package server

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try, Using}

import dd.configurators.ConfMain
import dd.finders.{LuceneDocsFinder, ScoredDocument}
import dd.interfaces.Document
import dd.{NGAnalyzer, SimilarDocs}
import jakarta.servlet.http.{HttpServlet, HttpServletRequest, HttpServletResponse}
import org.apache.lucene.document.{Document as LuceneDocument, Field, StoredField, TextField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, SegmentInfos}
import org.apache.lucene.store.FSDirectory
import org.eclipse.jetty.ee11.servlet.{ServletContextHandler, ServletHolder}
import org.eclipse.jetty.server.Server as JettyServer
import play.api.libs.json.{JsArray, JsNull, JsNumber, JsObject, JsString, JsValue, Json}

/**
 * Jetty HTTP server of the DeDup2 JSON services, under the context path
 * /DeDup2: the services at /DeDup2/services/..., the documentation page at
 * /DeDup2/ and the user manual at /DeDup2/manual.html.
 */
object Services:
  /** Port used when --port is not given. */
  private val DefaultPort = 7071

  /**
   * Starts the HTTP server and blocks until it stops. Schemas are read from
   * the directory in the "services.confDir" system property ("conf") and
   * indexes from "services.indexesDir" ("indexes").
   *
   * @param args nothing, or {@code --port=<port>} (default 7071)
   * @throws IllegalArgumentException for invalid arguments
   */
  def main(args: Array[String]): Unit =
    val port = parsePort(args).fold(error => throw new IllegalArgumentException(error), identity)
    val confDirectory = Paths.get(System.getProperty("services.confDir", "conf"))
    val indexesDirectory = Paths.get(System.getProperty("services.indexesDir", "indexes"))
    val jetty = JettyServer(port)
    val context = ServletContextHandler(ServletContextHandler.NO_SESSIONS)
    context.setContextPath("/DeDup2")
    context.addServlet(ServletHolder(ServicesServlet(confDirectory, indexesDirectory)), "/services/*")
    // Documentation page at the application root: "" maps /DeDup2/ exactly.
    val indexPage = ServletHolder(ResourceServlet("/server/index.html", "text/html; charset=utf-8"))
    context.addServlet(indexPage, "")
    context.addServlet(indexPage, "/index.html")
    context.addServlet(ServletHolder(ResourceServlet("/server/DeDup2.png", "image/png")), "/DeDup2.png")
    // User manual, generated from doc/*.odt by bin/manual2html.py.
    context.addServlet(ServletHolder(ResourceServlet("/server/manual.html", "text/html; charset=utf-8")), "/manual.html")
    jetty.setHandler(context)

    sys.addShutdownHook:
      if jetty.isRunning then jetty.stop()

    jetty.start()
    jetty.join()

  /**
   * Parses the optional server port argument.
   * @param args server command-line arguments
   * @return the positive port, 7071 without arguments, or the error message
   *         (usage text for unknown arguments)
   */
  private def parsePort(args: Array[String]): Either[String, Int] =
    args.toSeq match
      case Seq() => Right(DefaultPort)
      case Seq(value) if value.startsWith("--port=") =>
        value.stripPrefix("--port=").toIntOption.filter(_ > 0).toRight("--port must be a positive integer")
      case _ => Left("usage: server.Services [--port=<port>]")

/**
 * Serves a classpath resource of the documentation page: the page itself
 * (server/index.html) at /DeDup2/ and /DeDup2/index.html, its image
 * (server/DeDup2.png) at /DeDup2/DeDup2.png and the user manual
 * (server/manual.html) at /DeDup2/manual.html.
 * @param resource classpath resource path
 * @param contentType HTTP content type of the resource
 */
private final class ResourceServlet(resource: String,
                                    contentType: String) extends HttpServlet:

  /**
   * Writes the whole resource with HTTP 200, or 404 when it is missing.
   *
   * @param request HTTP request (not used)
   * @param response HTTP response
   */
  override def doGet(request: HttpServletRequest,
                     response: HttpServletResponse): Unit =
    Option(getClass.getResourceAsStream(resource)) match
      case Some(stream) =>
        val content: Array[Byte] = Using.resource(stream)(_.readAllBytes())
        response.setStatus(HttpServletResponse.SC_OK)
        response.setContentType(contentType)
        response.setContentLength(content.length)
        response.getOutputStream.write(content)
      case None =>
        response.sendError(HttpServletResponse.SC_NOT_FOUND, s"Missing resource $resource")

/**
 * Servlet of the JSON services: list schemas and indexes, read a schema,
 * search duplicates, insert, delete and optimize index documents. Index
 * changes are serialized by a lock shared by the servlet.
 *
 * @param confDirectory directory of the schemas (conf/<schema>.cfg)
 * @param indexesDirectory directory of the Lucene indexes
 */
private final class ServicesServlet(confDirectory: Path,
                                    indexesDirectory: Path) extends HttpServlet:
  private val ConfigExtension = ".cfg"
  private val SchemaPrefix = "/schema/"
  private val HiddenFields = Set("user", "pswd", "password", "credentials")
  private val DeletePrefix = "/delete/"
  private val OptimizePrefix = "/optimize/"
  private val PutPrefix = "/put/"
  private val IdField = "id"
  private val DbaseField = "dbase"
  private val OccurrenceSeparator = "//@//"
  private val JsonContentType = "application/json"
  private val PutUsage =
    s"Use POST /DeDup2/services/put/<schema>/<id> with Content-Type $JsonContentType"
  private val DuplicatesPath = "/get/duplicates"
  private val PostDuplicatesPath = "/duplicates"
  private val FormContentType = "application/x-www-form-urlencoded"
  private val DatabaseParameter = "database"
  private val SchemaParameter = "schema"
  private val QuantityParameter = "quantity"
  private val ControlParameters = Set(SchemaParameter, QuantityParameter)
  private val DefaultQuantity = 10
  private val DefaultMaxDocs = 1000
  private val indexLock = new Object

  /**
   * Invalid client request, answered with HTTP 400.
   *
   * @param message error message returned to the client
   */
  private final class RequestError(message: String) extends IllegalArgumentException(message)

  /**
   * Dispatches POST requests: /duplicates (form body only, otherwise 415)
   * and /put/<schema>/<id>; any other path answers 404.
   *
   * @param request HTTP request
   * @param response HTTP response
   */
  override def doPost(request: HttpServletRequest,
                      response: HttpServletResponse): Unit =
    Option(request.getPathInfo).getOrElse("") match
      case PostDuplicatesPath =>
        if Option(request.getContentType).exists(_.toLowerCase(java.util.Locale.ROOT).startsWith(FormContentType)) then
          writeDuplicates(request, response, "duplicates")
        else
          writeJson(response, HttpServletResponse.SC_UNSUPPORTED_MEDIA_TYPE, Json.obj("STATUS" -> "ERROR",
            "MESSAGE" -> s"Content-Type must be $FormContentType, got: ${Option(request.getContentType).getOrElse("")}"))
      case path if path.startsWith(PutPrefix) => writePut(request, response, path.stripPrefix(PutPrefix))
      case path if path == PutPrefix.stripSuffix("/") =>
        writeJson(response, HttpServletResponse.SC_BAD_REQUEST, errorJson(PutUsage))
      case other =>
        writeJson(response, HttpServletResponse.SC_NOT_FOUND, errorJson(s"Unknown service: $other"))

  /**
   * Dispatches GET requests: /schemas, /indexes, /schema/<name>,
   * /delete/<index>/<id>, /optimize/<index> and /get/duplicates. POST-only
   * paths answer 405 with an "Allow: POST" header; unknown paths answer 404.
   *
   * @param request HTTP request
   * @param response HTTP response
   */
  override def doGet(request: HttpServletRequest,
                     response: HttpServletResponse): Unit =
    Option(request.getPathInfo).getOrElse("") match
      case "/schemas" => writeList(response, "schemas", schemas())
      case "/indexes" => writeList(response, "indexes", indexes())
      case path if path.startsWith(SchemaPrefix) => writeSchema(response, path.stripPrefix(SchemaPrefix))
      case path if path.startsWith(DeletePrefix) => writeDelete(response, path.stripPrefix(DeletePrefix))
      case path if path.startsWith(OptimizePrefix) => writeOptimize(response, path.stripPrefix(OptimizePrefix))
      case DuplicatesPath => writeDuplicates(request, response, "get/duplicates")
      case path if path == PutPrefix.stripSuffix("/") || path.startsWith(PutPrefix) =>
        response.setHeader("Allow", "POST")
        writeJson(response, HttpServletResponse.SC_METHOD_NOT_ALLOWED, errorJson(PutUsage))
      case PostDuplicatesPath =>
        response.setHeader("Allow", "POST")
        writeJson(response, HttpServletResponse.SC_METHOD_NOT_ALLOWED,
          errorJson(s"Use POST /DeDup2/services/duplicates with Content-Type $FormContentType, or GET /DeDup2/services/get/duplicates"))
      case other =>
        writeJson(response, HttpServletResponse.SC_NOT_FOUND, errorJson(s"Unknown service: $other"))

  /**
   * Lists the configuration files available in the conf directory. Only
   * files directly in it are listed: the self-check schemas in conf/self are
   * not services schemas, and a schema name cannot hold a '/', so they are
   * not reachable by the other services either.
   * @return sorted configuration names without the .cfg extension, or a
   *         failure when the directory cannot be listed
   */
  private def schemas(): Try[Seq[String]] =
    listNames(confDirectory, path => Files.isRegularFile(path) && path.getFileName.toString.endsWith(ConfigExtension))
      .map(_.map(_.stripSuffix(ConfigExtension)))

  /**
   * Lists the directories of the indexes directory (not checked to be indexes).
   * @return sorted directory names, or a failure when it cannot be listed
   */
  private def indexes(): Try[Seq[String]] =
    listNames(indexesDirectory, Files.isDirectory(_))

  /**
   * Writes the JSON content of conf/<schemaName>.cfg without credentials
   * (see {@link withoutHiddenFields}): 400 for a name that leaves the conf
   * directory, 404 for an unknown schema, 500 for invalid JSON.
   * @param response HTTP response
   * @param schemaName configuration name without the .cfg extension
   */
  private def writeSchema(response: HttpServletResponse,
                          schemaName: String): Unit =
    val baseDirectory = confDirectory.toAbsolutePath.normalize
    val configFile = baseDirectory.resolve(schemaName + ConfigExtension).normalize
    val validName = schemaName.nonEmpty && !schemaName.contains('/') && configFile.getParent == baseDirectory

    if !validName then
      writeJson(response, HttpServletResponse.SC_BAD_REQUEST, errorJson(s"Invalid schema name: $schemaName"))
    else if !Files.isRegularFile(configFile) then
      writeJson(response, HttpServletResponse.SC_NOT_FOUND, errorJson(s"Unknown schema: $schemaName"))
    else
      Try(Json.parse(Files.readString(configFile, StandardCharsets.UTF_8))) match
        case Success(content) => writeJson(response, HttpServletResponse.SC_OK, withoutHiddenFields(content))
        case Failure(error) =>
          writeJson(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR,
                    errorJson(s"Invalid schema $schemaName: ${error.getMessage}"))

  /**
   * Deletes the documents whose id field equals the requested value and
   * writes the resulting STATUS: "OK" (200), "NOT FOUND" (404) or "ERROR"
   * (500, also for an invalid path or index name).
   * @param response HTTP response
   * @param arguments request path after /delete/, in the form <index>/<id>
   */
  private def writeDelete(response: HttpServletResponse,
                          arguments: String): Unit =
    val result: Try[Int] =
      arguments.split("/", 2) match
        case Array(indexName, id) if indexName.nonEmpty && id.trim.nonEmpty =>
          indexPath(indexName).flatMap(deleteById(_, id.trim))
        case _ => Failure(IllegalArgumentException(s"Invalid delete request: $arguments"))

    result match
      case Success(deleted) if deleted > 0 =>
        writeJson(response, HttpServletResponse.SC_OK, Json.obj("STATUS" -> "OK"))
      case Success(_) =>
        writeJson(response, HttpServletResponse.SC_NOT_FOUND, Json.obj("STATUS" -> "NOT FOUND"))
      case Failure(error) =>
        Console.err.println(s"Services/delete/$arguments: ${error.getMessage}")
        writeJson(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR, Json.obj("STATUS" -> "ERROR"))

  /**
   * Optimizes an index, merging all its segments into one (Lucene
   * forceMerge(1)), which also physically removes the deleted documents, as
   * the legacy DeDup GET /optimize/{database} service does. It may take long
   * on large indexes; searches running meanwhile keep working. Answers the
   * segment counts before and after, 400 for an invalid or unknown index,
   * 500 for other errors.
   * @param response HTTP response
   * @param indexName request path after /optimize/, the index name
   */
  private def writeOptimize(response: HttpServletResponse,
                            indexName: String): Unit =
    val result: Try[(Int, Int)] =
      if indexName.isEmpty || indexName.contains('/') then Failure(RequestError(s"Invalid optimize request, expected optimize/<database>: $indexName"))
      else requestIndexPath(indexName).flatMap(optimizeIndex)

    result match
      case Success((before, after)) =>
        writeJson(response, HttpServletResponse.SC_OK, Json.obj("STATUS" -> "OK", "segmentsBefore" -> before, "segmentsAfter" -> after))
      case Failure(error: RequestError) =>
        writeJson(response, HttpServletResponse.SC_BAD_REQUEST, Json.obj("STATUS" -> "ERROR", "MESSAGE" -> error.getMessage))
      case Failure(error) =>
        Console.err.println(s"Services/optimize/$indexName: ${error.getMessage}")
        writeJson(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR,
                  Json.obj("STATUS" -> "ERROR", "MESSAGE" -> Option(error.getMessage).getOrElse(error.toString)))

  /**
   * Merges the segments of an index into a single one and commits, holding
   * the index lock.
   * @param path Lucene index path
   * @return number of segments before and after the merge, or the Lucene failure
   */
  private def optimizeIndex(path: Path): Try[(Int, Int)] =
    indexLock.synchronized:
      Using.Manager: use =>
        val directory = use(FSDirectory.open(path))
        val before = SegmentInfos.readLatestCommit(directory).size
        val config = new IndexWriterConfig().setOpenMode(IndexWriterConfig.OpenMode.APPEND)
        val writer = use(new IndexWriter(directory, config))
        writer.forceMerge(1)
        writer.commit()
        (before, SegmentInfos.readLatestCommit(directory).size)

  /**
   * Resolves an index name to an existing Lucene index inside the indexes directory.
   * @param indexName index directory name
   * @return index path, or a failure when the name or the index is invalid
   */
  private def indexPath(indexName: String): Try[Path] =
    Try:
      val baseDirectory = indexesDirectory.toAbsolutePath.normalize
      val path = baseDirectory.resolve(indexName).normalize
      require(path.getParent == baseDirectory, s"Invalid index name: $indexName")
      require(Files.isDirectory(path), s"Unknown index: $indexName")
      Using.resource(FSDirectory.open(path)): directory =>
        require(DirectoryReader.indexExists(directory), s"Not a Lucene index: $indexName")
      path

  /**
   * Deletes every live document whose stored id field equals the given value.
   *
   * The id field is stored but not indexed, so matching documents are found by
   * scanning the stored fields instead of using a term query.
   *
   * Runs under the index lock and commits only when something was deleted.
   *
   * @param path Lucene index path
   * @param id id value to delete (compared after trimming the stored value)
   * @return number of deleted documents, or the Lucene failure
   */
  private def deleteById(path: Path,
                         id: String): Try[Int] =
    indexLock.synchronized:
      Using.Manager: use =>
        val directory = use(FSDirectory.open(path))
        val config = new IndexWriterConfig().setOpenMode(IndexWriterConfig.OpenMode.APPEND)
        val writer = use(new IndexWriter(directory, config))
        val reader = use(DirectoryReader.open(writer))
        val matches: Seq[Int] = documentsWithId(reader, id)

        matches.foreach: docId =>
          if writer.tryDeleteDocument(reader, docId) == -1 then
            throw IllegalStateException(s"Could not delete Lucene document $docId")
        if matches.nonEmpty then writer.commit()
        matches.size

  /**
   * Finds the live documents whose stored id field equals the given value.
   *
   * The id field is stored but not indexed, so the stored fields are scanned
   * instead of running a term query.
   *
   * @param reader index reader
   * @param id id value to look for
   * @return global Lucene document numbers of the matching documents
   */
  private def documentsWithId(reader: DirectoryReader,
                              id: String): Seq[Int] =
    val idOnly = java.util.Set.of(IdField)
    reader.leaves().asScala.toSeq.flatMap: leaf =>
      val leafReader = leaf.reader()
      val liveDocs = leafReader.getLiveDocs
      val storedFields = leafReader.storedFields()
      (0 until leafReader.maxDoc())
        .filter(doc => liveDocs == null || liveDocs.get(doc))
        .filter(doc => Option(storedFields.document(doc, idOnly).get(IdField)).exists(_.trim == id))
        .map(leaf.docBase + _)

  /**
   * Inserts a new document, built from the JSON request body, into the index
   * named in the schema (finder.lucene.index) and writes the resulting
   * STATUS: "OK" (201), "ALREADY EXISTS" (409) when the id is present, or
   * "ERROR" with a message (400 for client errors, 500 otherwise).
   *
   * @param request HTTP request whose body is a JSON object with the document fields
   * @param response HTTP response
   * @param arguments request path after /put/, in the form <schema>/<id>
   */
  private def writePut(request: HttpServletRequest,
                       response: HttpServletResponse,
                       arguments: String): Unit =
    val result: Try[Boolean] =
      for
        (schemaName, id) <- putArguments(arguments)
        _ <- requireJsonContent(request)
        schema <- schemaFields(schemaName)
        path <- schemaIndexPath(schemaName, schema)
        body <- Try(Json.parse(request.getInputStream)).recoverWith:
          case error => Failure(RequestError(s"Invalid JSON body: ${error.getMessage}"))
        fields <- documentFields(body, id, schema)
        inserted <- insertDocument(path, id, schema.searchField, fields)
      yield inserted

    result match
      case Success(true) =>
        writeJson(response, HttpServletResponse.SC_CREATED, Json.obj("STATUS" -> "OK"))
      case Success(false) =>
        writeJson(response, HttpServletResponse.SC_CONFLICT, Json.obj("STATUS" -> "ALREADY EXISTS"))
      case Failure(error: RequestError) =>
        writeJson(response, HttpServletResponse.SC_BAD_REQUEST, Json.obj("STATUS" -> "ERROR", "MESSAGE" -> error.getMessage))
      case Failure(error) =>
        Console.err.println(s"Services/put/$arguments: ${error.getMessage}")
        writeJson(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR, Json.obj("STATUS" -> "ERROR", "MESSAGE" -> error.getMessage))

  /**
   * Resolves an index named by the client (see {@link indexPath}).
   *
   * @param indexName index directory name from the request
   * @return the index path, or a {@link RequestError} (HTTP 400) for an
   *         invalid or unknown index
   */
  private def requestIndexPath(indexName: String): Try[Path] =
    indexPath(indexName).recoverWith:
      case error: IllegalArgumentException => Failure(RequestError(error.getMessage.stripPrefix("requirement failed: ")))

  /**
   * Resolves the index named in the schema (finder.lucene.index) inside the
   * indexes directory, using only its directory name ("indexes/LILACS_Sas"
   * becomes LILACS_Sas). A missing index is a server configuration error
   * (HTTP 500), not a client error.
   * @param schemaName configuration name, used in the error message
   * @param schema fields and index of the schema
   * @return index path, or an IllegalStateException (HTTP 500) when it is
   *         missing or not an index
   */
  private def schemaIndexPath(schemaName: String,
                              schema: SchemaFields): Try[Path] =
    indexPath(schema.indexName).recoverWith:
      case error: IllegalArgumentException =>
        Failure(IllegalStateException(
          s"Schema $schemaName points to index ${schema.indexName}: ${error.getMessage.stripPrefix("requirement failed: ")}"))

  /**
   * Candidate document found in the schema index.
   * @param database index where the document was found
   * @param found document with its Lucene score and search field similarity
   */
  private final case class Duplicate(database: String,
                                     found: ScoredDocument)

  /**
   * Finds the documents of the schema index that are duplicated or very
   * similar to the document described by the query parameters.
   *
   * Serves both GET /get/duplicates (query string) and POST /duplicates
   * (application/x-www-form-urlencoded body), with the same response as the
   * legacy DeDup services.
   *
   * Parameters: schema, quantity (default 10) and the document fields defined
   * in the schema; the schema search field is required. The index is the one
   * named in the schema (finder.lucene.index); the legacy database parameter
   * is rejected. Candidates are those accepted by the
   * schema finder (minSimilarity, auxQuery, maxDocs) and, when the schema
   * defines a heuristic, by that heuristic. They are sorted by similarity and
   * Lucene score, and the first quantity ones are returned.
   *
   * @param request HTTP request with the query or form parameters
   * @param response HTTP response
   * @param service service name used in the error log
   */
  private def writeDuplicates(request: HttpServletRequest,
                              response: HttpServletResponse,
                              service: String): Unit =
    response.setHeader("Access-Control-Allow-Origin", "*")
    val parameters: Seq[(String, Seq[String])] =
      request.getParameterMap.asScala.toSeq.map((name, values) => name -> values.toSeq)
    val result: Try[Seq[Duplicate]] =
      for
        _ <- rejectDatabaseParameter(parameters)
        schemaName <- singleParameter(parameters, SchemaParameter)
        quantity <- quantityParameter(parameters)
        schema <- schemaFields(schemaName)
        document <- queryDocument(parameters, schema)
        path <- schemaIndexPath(schemaName, schema)
        config <- ConfMain.parseSearchConfig(confDirectory.resolve(schemaName + ConfigExtension).toFile)
        duplicates <- findDuplicates(Seq(schema.indexName -> path), config, document)
      yield duplicates
        .sortBy(duplicate => (-duplicate.found.similarity, -duplicate.found.score))
        .take(quantity)

    result match
      case Success(duplicates) =>
        writeJson(response, HttpServletResponse.SC_OK, Json.obj(
          "params" -> parametersJson(parameters),
          "total" -> duplicates.size,
          "result" -> duplicates.map(duplicateJson)
        ))
      case Failure(error: RequestError) =>
        writeJson(response, HttpServletResponse.SC_BAD_REQUEST, Json.obj("STATUS" -> "ERROR", "MESSAGE" -> error.getMessage))
      case Failure(error) =>
        Console.err.println(s"Services/$service?${Option(request.getQueryString).getOrElse("")}: ${error.getMessage}")
        writeJson(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR,
                  Json.obj("STATUS" -> "ERROR", "MESSAGE" -> Option(error.getMessage).getOrElse(error.toString)))

  /**
   * Rejects the legacy database parameter: the index now comes from the
   * schema, and silently ignoring it could hide a wrong client call.
   *
   * @param parameters request parameters
   * @return a {@link RequestError} when "database" is present
   */
  private def rejectDatabaseParameter(parameters: Seq[(String, Seq[String])]): Try[Unit] =
    if parameters.exists(_._1 == DatabaseParameter) then
      Failure(RequestError(s"Parameter $DatabaseParameter is no longer accepted: the index is the one named in the schema"))
    else Success(())

  /**
   * Reads the non-empty values of a required, possibly repeated, parameter.
   *
   * @param parameters request parameters
   * @param name parameter name
   * @return trimmed distinct values, or a {@link RequestError} when there is none
   */
  private def parameterValues(parameters: Seq[(String, Seq[String])],
                              name: String): Try[Seq[String]] =
    val values = parameters.collect { case (`name`, values) => values }.flatten.map(_.trim).filter(_.nonEmpty)
    if values.isEmpty then Failure(RequestError(s"Missing parameter: $name"))
    else Success(values.distinct)

  /**
   * Reads a required parameter that must have exactly one (distinct) value.
   *
   * @param parameters request parameters
   * @param name parameter name
   * @return the trimmed value, or a {@link RequestError} when it is missing
   *         or has several values
   */
  private def singleParameter(parameters: Seq[(String, Seq[String])],
                              name: String): Try[String] =
    parameterValues(parameters, name).flatMap:
      case Seq(value) => Success(value)
      case _ => Failure(RequestError(s"Parameter $name must have a single value"))

  /**
   * Reads the optional quantity parameter, a positive integer.
   *
   * @param parameters request parameters
   * @return the quantity, 10 when absent, or a {@link RequestError} for an
   *         invalid value
   */
  private def quantityParameter(parameters: Seq[(String, Seq[String])]): Try[Int] =
    if !parameters.exists(_._1 == QuantityParameter) then Success(DefaultQuantity)
    else
      singleParameter(parameters, QuantityParameter).flatMap: value =>
        value.toIntOption.filter(_ > 0).toRight(RequestError(s"Parameter $QuantityParameter must be a positive integer: $value")).toTry

  /**
   * Builds the document to be compared from the field parameters.
   *
   * Every parameter other than schema and quantity must be a field
   * of the schema. A value may hold several occurrences separated by //@//.
   *
   * @param parameters request parameters
   * @param schema fields accepted by the schema
   * @return document with the search field first (its occurrences joined by
   *         spaces), or a {@link RequestError} for unknown parameters or an
   *         empty search field
   */
  private def queryDocument(parameters: Seq[(String, Seq[String])],
                            schema: SchemaFields): Try[Document] =
    Try:
      val fieldParameters = parameters.filterNot((name, _) => ControlParameters.contains(name))
      val unknown = fieldParameters.map(_._1).filterNot(schema.allowed.contains).sorted
      if unknown.nonEmpty then
        throw RequestError(s"Parameters not in schema: ${unknown.mkString(", ")}. Allowed: ${schema.allowed.toSeq.sorted.mkString(", ")}")

      val fields = fieldParameters.flatMap: (name, values) =>
        values.flatMap(_.split(java.util.regex.Pattern.quote(OccurrenceSeparator), -1)).map(_.trim).filter(_.nonEmpty).map(name -> _)
      val (search, others) = fields.partition(_._1 == schema.searchField)
      if search.isEmpty then
        throw RequestError(s"Parameter ${schema.searchField} is required and must not be empty")

      Document((schema.searchField -> search.map(_._2).mkString(" ")) +: others)

  /**
   * Searches the document in every index and keeps the candidates accepted
   * by the schema heuristic, when there is one.
   *
   * @param indexes requested index names and paths
   * @param config schema search options
   * @param document document to be compared; its first field is the query
   * @return candidates found in all indexes, in ranking order per index, or
   *         the first index or search failure
   */
  private def findDuplicates(indexes: Seq[(String, Path)],
                             config: ConfMain.SearchConfig,
                             document: Document): Try[Seq[Duplicate]] =
    val comparators = SimilarDocs.includeIndexedFieldDiceComparator(config.searchField, config.minSimilarity, config.comparators)
    val query = document.fields.head._2

    indexes.foldLeft(Try(Seq.empty[Duplicate])):
      case (acc, (name, path)) =>
        acc.flatMap: found =>
          Try(LuceneDocsFinder(path.toString, config.searchField, config.minSimilarity)).flatMap: finder =>
            try
              finder.findScoredDocs(config.searchField, query, config.auxQuery, config.maxDocs.getOrElse(DefaultMaxDocs)).map: candidates =>
                val accepted = config.heuristic match
                  case None => candidates
                  case Some(heuristic) =>
                    val prepared = comparators.map(_.prepare(document))
                    candidates.filter(candidate => heuristic.isDuplicated(candidate.document, prepared.map(_.compare(candidate.document))))
                found ++ accepted.map(Duplicate(name, _)).toSeq
            finally finder.close()

  /**
   * Splits values on //@// (ignoring the surrounding spaces), as the legacy DeDup does.
   *
   * @param values field or parameter values
   * @return all occurrences, empty ones included
   */
  private def occurrences(values: Seq[String]): Seq[String] =
    values.flatMap(_.split(" *" + java.util.regex.Pattern.quote(OccurrenceSeparator) + " *", -1))

  /**
   * Converts values into JSON: one occurrence becomes a JSON string, several
   * become a JSON array.
   *
   * @param values field or parameter values
   * @return JSON string or array of strings
   */
  private def occurrencesJson(values: Seq[String]): JsValue =
    occurrences(values) match
      case Seq(value) => JsString(value)
      case several => JsArray(several.map(JsString(_)))

  /**
   * Echoes the request parameters as the legacy DeDup does: keys in
   * alphabetical order, "id":"?" added when the request has no id, and
   * values split on //@// (one occurrence as a string, several as an array).
   *
   * @param parameters request parameters
   * @return the echoed parameters
   */
  private def parametersJson(parameters: Seq[(String, Seq[String])]): JsObject =
    val withId = if parameters.exists(_._1 == IdField) then parameters else parameters :+ (IdField -> Seq("?"))
    JsObject(withId.sortBy(_._1).map((name, values) => name -> occurrencesJson(values)))

  /**
   * Converts a candidate into JSON. Repeated fields, or values holding
   * occurrences separated by //@//, become arrays, as in the legacy DeDup.
   *
   * @param duplicate candidate and the index where it was found
   * @return object with "score", "similarity" and "database" (as strings)
   *         followed by the document fields in their original order
   */
  private def duplicateJson(duplicate: Duplicate): JsObject =
    val header = Seq(
      "score" -> duplicate.found.score.toString,
      "similarity" -> duplicate.found.similarity.toString,
      "database" -> duplicate.database
    )
    val reserved = header.map(_._1).toSet
    val fields = duplicate.found.document.fields
      .filterNot((name, _) => reserved.contains(name))
      .groupMap(_._1)(_._2)
    val order = duplicate.found.document.fields.map(_._1).distinct.filter(fields.contains)
    JsObject(header.map((name, value) => name -> JsString(value)) ++ order.map(name => name -> occurrencesJson(fields(name))))

  /**
   * Splits the put request path into schema and document id.
   *
   * @param arguments path after /put/
   * @return (schema, trimmed id), or a {@link RequestError} when either is
   *         empty or the id contains "/"
   */
  private def putArguments(arguments: String): Try[(String, String)] =
    arguments.split("/", 2) match
      case Array(schemaName, id) if schemaName.nonEmpty && id.trim.nonEmpty && !id.contains('/') =>
        Success((schemaName, id.trim))
      case _ => Failure(RequestError(s"Invalid put request, expected put/<schema>/<id>: $arguments"))

  /**
   * Accepts only JSON request bodies.
   *
   * @param request HTTP request
   * @return a {@link RequestError} unless the Content-Type starts with application/json
   */
  private def requireJsonContent(request: HttpServletRequest): Try[Unit] =
    val contentType = Option(request.getContentType).getOrElse("")
    if contentType.toLowerCase(java.util.Locale.ROOT).startsWith(JsonContentType) then Success(())
    else Failure(RequestError(s"Content-Type must be $JsonContentType, got: $contentType"))

  /**
   * Fields accepted by a schema.
   * @param searchField indexed field, required in every document
   * @param allowed every field the schema accepts
   * @param indexName directory name of the schema index (finder.lucene.index)
   */
  private final case class SchemaFields(searchField: String,
                                        allowed: Set[String],
                                        indexName: String)

  /**
   * Reads the fields accepted by conf/<schemaName>.cfg (the finder search
   * field, the comparator fields, the reporter otherFields, dbase and id)
   * and the directory name of its finder.lucene.index.
   * @param schemaName configuration name without the .cfg extension
   * @return fields and index of the schema; a {@link RequestError} for an
   *         invalid or unknown name; another failure for invalid JSON or a
   *         schema without search field or index
   */
  private def schemaFields(schemaName: String): Try[SchemaFields] =
    val baseDirectory = confDirectory.toAbsolutePath.normalize
    val configFile = baseDirectory.resolve(schemaName + ConfigExtension).normalize
    if schemaName.contains('/') || configFile.getParent != baseDirectory then
      Failure(RequestError(s"Invalid schema name: $schemaName"))
    else if !Files.isRegularFile(configFile) then
      Failure(RequestError(s"Unknown schema: $schemaName"))
    else
      Try:
        val json = Json.parse(Files.readString(configFile, StandardCharsets.UTF_8))
        val searchField = (json \ "finder" \ "lucene" \ "searchField").asOpt[String].filter(_.nonEmpty)
          .getOrElse(throw IllegalStateException(s"Schema $schemaName has no finder.lucene.searchField"))
        val indexName = (json \ "finder" \ "lucene" \ "index").asOpt[String].map(_.trim).filter(_.nonEmpty)
          .flatMap(index => Option(Paths.get(index).getFileName)).map(_.toString)
          .getOrElse(throw IllegalStateException(s"Schema $schemaName has no finder.lucene.index"))
        /**
         * Collects a key of every entry of a configuration array, such as
         * the "fieldName" of every comparator.
         *
         * @param section root array name: "comparators" or "reporters"
         * @param key key read inside each entry's single block; a string or
         *            an array of strings
         * @return the values found, in order
         */
        def elementValues(section: String, key: String): Seq[String] =
          (json \ section).asOpt[JsArray].toSeq.flatMap(_.value).flatMap:
            case element: JsObject => element.values.toSeq.flatMap: specification =>
              (specification \ key).asOpt[String].toSeq ++ (specification \ key).asOpt[Seq[String]].toSeq.flatten
            case _ => Seq.empty
        val allowed = Set(IdField, DbaseField, searchField) ++
          elementValues("comparators", "fieldName") ++ elementValues("reporters", "otherFields")
        SchemaFields(searchField, allowed, indexName)

  /**
   * Validates the JSON body against the schema and converts it into field values.
   *
   * Strings and numbers are stored as text; arrays become occurrences joined
   * with //@//; null values are ignored.
   *
   * @param body JSON request body
   * @param id document id taken from the request path
   * @param schema fields accepted by the schema
   * @return document fields, with id first, or a {@link RequestError} for a
   *         non-object body, unknown fields, an id that differs from the
   *         path, an empty search field or an unsupported value type
   */
  private def documentFields(body: JsValue,
                             id: String,
                             schema: SchemaFields): Try[Seq[(String, String)]] =
    Try:
      val obj = body match
        case value: JsObject => value
        case _ => throw RequestError("The JSON body must be an object with the document fields")

      val unknown = obj.keys.toSeq.filterNot(schema.allowed.contains).sorted
      if unknown.nonEmpty then
        throw RequestError(s"Fields not in schema: ${unknown.mkString(", ")}. Allowed: ${schema.allowed.toSeq.sorted.mkString(", ")}")

      /**
       * Converts a JSON value into field text.
       *
       * @param field field name, used in the error message
       * @param value JSON value
       * @return the string, the number as text, or the non-empty array
       *         elements joined with //@//
       * @throws RequestError for booleans, objects and nested nulls
       */
      def text(field: String, value: JsValue): String =
        value match
          case JsString(str) => str
          case number: JsNumber => number.toString
          case JsArray(values) => values.map(text(field, _)).map(_.trim).filter(_.nonEmpty).mkString(OccurrenceSeparator)
          case _ => throw RequestError(s"Field $field must be a string, a number or an array of them")

      val values = obj.fields.toSeq.collect:
        case (name, value) if value != JsNull => name -> text(name, value)

      values.collectFirst { case (IdField, value) if value.trim != id => value }.foreach: value =>
        throw RequestError(s"Body id '$value' differs from the path id '$id'")
      if !values.exists { case (name, value) => name == schema.searchField && value.trim.nonEmpty } then
        throw RequestError(s"Field ${schema.searchField} is required and must not be empty")

      (IdField -> id) +: values.filterNot(_._1 == IdField)

  /**
   * Adds the document to the index unless a document with the same id exists.
   *
   * The search field is indexed with the NGAnalyzer and stored, and the other
   * fields are only stored, as in Tools.createLuceneIndex.
   *
   * @param path Lucene index path
   * @param id document id
   * @param searchField indexed field
   * @param fields document fields
   * @return true when inserted (and committed), false when the id already
   *         exists, or the Lucene failure
   */
  private def insertDocument(path: Path,
                             id: String,
                             searchField: String,
                             fields: Seq[(String, String)]): Try[Boolean] =
    indexLock.synchronized:
      Using.Manager: use =>
        val directory = use(FSDirectory.open(path))
        val config = new IndexWriterConfig(new NGAnalyzer()).setOpenMode(IndexWriterConfig.OpenMode.APPEND)
        val writer = use(new IndexWriter(directory, config))
        val exists = Using.resource(DirectoryReader.open(writer))(documentsWithId(_, id).nonEmpty)
        if !exists then
          val document = new LuceneDocument()
          fields.foreach:
            case (name, value) if name == searchField => document.add(new TextField(name, value, Field.Store.YES))
            case (name, value) => document.add(new StoredField(name, value))
          writer.addDocument(document)
          writer.commit()
        !exists

  /**
   * Removes credential elements (user, pswd, password and credentials,
   * ignoring case), at any nesting level, from a JSON value.
   * @param json JSON value to sanitize
   * @return JSON value without the hidden fields
   */
  private def withoutHiddenFields(json: JsValue): JsValue =
    json match
      case JsObject(fields) =>
        JsObject(fields.collect:
          case (name, value) if !HiddenFields.contains(name.toLowerCase(java.util.Locale.ROOT)) => name -> withoutHiddenFields(value))
      case JsArray(values) => JsArray(values.map(withoutHiddenFields))
      case other => other

  /**
   * Lists the sorted names of the directory entries accepted by the filter.
   *
   * @param directory directory to list
   * @param accept filter of the entries
   * @return sorted file names, or a failure when the directory cannot be listed
   */
  private def listNames(directory: Path,
                        accept: Path => Boolean): Try[Seq[String]] =
    Using(Files.list(directory)):
      _.iterator().asScala
        .filter(accept)
        .map(_.getFileName.toString)
        .toSeq
        .sorted

  /**
   * Writes {@code {"<element>": [...]}} with HTTP 200, or {@code {"error": ...}}
   * with HTTP 500 when the names could not be read.
   *
   * @param response HTTP response
   * @param element name of the array
   * @param names listed names
   */
  private def writeList(response: HttpServletResponse,
                        element: String,
                        names: Try[Seq[String]]): Unit =
    names match
      case Success(values) => writeJson(response, HttpServletResponse.SC_OK, Json.obj(element -> values))
      case Failure(error) => writeJson(response, HttpServletResponse.SC_INTERNAL_SERVER_ERROR, errorJson(error.getMessage))

  /**
   * Builds the JSON body used for error responses of the listing services.
   *
   * @param message error message
   * @return {@code {"error": message}}
   */
  private def errorJson(message: String): JsObject = Json.obj("error" -> message)

  /**
   * Writes a compact JSON response in UTF-8 with the given HTTP status.
   *
   * @param response HTTP response
   * @param status HTTP status code
   * @param body JSON body
   */
  private def writeJson(response: HttpServletResponse,
                        status: Int,
                        body: JsValue): Unit =
    response.setStatus(status)
    response.setCharacterEncoding(StandardCharsets.UTF_8.name)
    response.setContentType("application/json")
    response.getWriter.print(Json.stringify(body))
