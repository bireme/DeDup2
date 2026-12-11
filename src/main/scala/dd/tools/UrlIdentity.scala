package dd.tools

import java.io.InputStream
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.{Charset, StandardCharsets}
import java.security.MessageDigest
import java.time.Duration
import java.util.HexFormat
import java.util.concurrent.{Callable, CompletableFuture, ConcurrentHashMap, ExecutorService, Executors, Future, TimeUnit}

import scala.collection.mutable
import scala.util.matching.Regex
import scala.util.{Try, Using}

import dd.comparators.UrlsComparator
import dd.interfaces.SimilarityStatus
import dd.interfaces.SimilarityStatus.{no, undefined, yes}

/**
 * Decides whether two URLs point to the same document. The checks run in
 * layers, from the cheapest to the most expensive, and the first layer able
 * to decide wins:
 *
 *  1. Offline: identifiers read from the URL itself (DOI in the URL, SciELO
 *     {@code pid}, SciELO article id in {@code /j/<journal>/a/<id>/}).
 *  1. Network: both URLs end, after redirects, at the same address (ignoring
 *     scheme, {@code www.}, trailing slash, language and tracking parameters).
 *  1. Network: identifiers published in the page metadata
 *     ({@code citation_doi} and similar, {@code <link rel="canonical">},
 *     {@code og:url}).
 *  1. Network: identical bodies (e.g. PDF) or similar visible text, after
 *     removing scripts, styles and tags (word 3-shingle Jaccard similarity).
 *
 * The result has three states: {@code yes} (same document), {@code no}
 * (different documents) and {@code undefined} (could not be decided, e.g. a
 * download failed). Pages downloaded successfully are cached by URL; failed
 * downloads are remembered for 30 minutes, so the same URL is not retried for
 * every pair. Each URL is downloaded by one thread at a time (other threads
 * wait for its result), a whole download is limited to 60 seconds, requests
 * to the same host are spaced out and 429/5xx answers are retried.
 *
 * {@link finalUri} only needs the address reached after the redirects: it
 * does not read the body and keeps only that address, in a cache of its own.
 * The body is read and analysed (hash, metadata, visible text) only for the
 * content layers ({@link status}).
 */
object UrlIdentity:
  /** Identifiers of a document, by kind: doi, scielo_pid, scielo_aid, canonical. */
  type Identifiers = Map[String, String]

  /** Identifier kinds, by decreasing priority; the first kind both sides share decides. */
  private val IdentifierKinds: Seq[String] = Seq("doi", "scielo_pid", "scielo_aid", "canonical")

  /** Minimum visible-text similarity for two pages to be the same document. */
  private[dd] val MinTextSimilarity: Double = 0.9

  /** Query parameters that do not change the document (language and tracking). */
  private val IgnoredParameters: Set[String] = Set("lang", "lng", "tlng", "nrm", "locale", "fbclid", "gclid")

  /** SciELO issue order used by ahead-of-print articles, whose pid changes on publication. */
  private val AheadOfPrintIssue: String = "0050"

  private val ConnectTimeout: Duration = Duration.ofSeconds(20)
  private val RequestTimeout: Duration = Duration.ofSeconds(40)
  /** Limit for a whole download: connection, retries and body. */
  private val DownloadTimeout: Duration = Duration.ofSeconds(60)
  /** How long a failed download is remembered before the URL is tried again. */
  private val FailureTtlMillis: Long = 30 * 60 * 1000L
  private val MaxBodyBytes: Int = 5 * 1024 * 1024
  private val MaxAttempts: Int = 3
  private val RetryDelayMillis: Long = 1000
  private val HostIntervalMillis: Long = 250
  private val MaxCacheSize: Int = 20000
  private val UserAgent: String = "DeDup2/1.0 (bibliographic deduplication)"

  private val DoiRegex: Regex = """(?i)\b(10\.\d{4,9}/[^\s"'<>&?#]+)""".r
  private val ScieloArticleRegex: Regex = """/j/[^/]+/a/([^/?#]+)""".r
  private val ScieloPidRegex: Regex = """(?i)^S\d{4}-[\dX]{4}\d{4}(\d{4})\d{5}$""".r
  private val MetaTagRegex: Regex = """(?is)<meta\s[^>]*>""".r
  private val LinkTagRegex: Regex = """(?is)<link\s[^>]*>""".r
  private val AttributeRegex: Regex = """(?s)([\w:.-]+)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'>]+))""".r
  private val CharsetRegex: Regex = """(?i)charset\s*=\s*["']?([\w.:-]+)""".r
  private val InvisibleRegex: Regex = """(?is)<(script|style|noscript|template)\b.*?</\1\s*>|<!--.*?-->""".r
  private val TagRegex: Regex = """(?s)<[^>]*>""".r
  private val EntityRegex: Regex = """&(#\d+|#x[\da-fA-F]+|[a-zA-Z]+);""".r

  /** Meta tag names (lower case) whose content holds the document DOI. */
  private val DoiMetaNames: Set[String] =
    Set("citation_doi", "dc.identifier", "dc.identifier.doi", "prism.doi", "bepress_citation_doi", "eprints.id_number")

  /**
   * What is kept of a downloaded URL.
   *
   * @param finalUri address reached after redirects
   * @param finalUrl normalized address reached after redirects
   * @param identifiers identifiers read from the final address and the page metadata
   * @param shingles hashes of the word 3-shingles of the visible text (empty for non-HTML)
   * @param bodyHash SHA-256 of the body
   */
  private[dd] final case class Page(finalUri: URI,
                                    finalUrl: String,
                                    identifiers: Identifiers,
                                    shingles: Set[Int],
                                    bodyHash: String)

  private lazy val httpClient: HttpClient =
    HttpClient.newBuilder()
      .connectTimeout(ConnectTimeout)
      .followRedirects(HttpClient.Redirect.NORMAL)
      .build()

  /**
   * Successful answer to a request.
   *
   * @param finalUri address reached after redirects
   * @param contentType Content-Type header, or an empty string
   * @param body body, limited to {@code MaxBodyBytes}; empty when it was not read
   */
  private final case class Response(finalUri: URI, contentType: String, body: Array[Byte])

  /** Final addresses of URLs requested without reading the body, by URL. */
  private val addresses: ConcurrentHashMap[String, URI] = ConcurrentHashMap()
  /** Pages downloaded and analysed successfully, by URL. */
  private val cache: ConcurrentHashMap[String, Page] = ConcurrentHashMap()
  /** Time (epoch millis) of the last failed request, by URL (shared by both caches). */
  private val failures: ConcurrentHashMap[String, java.lang.Long] = ConcurrentHashMap()
  /** Address requests in progress, by URL, so that each URL is requested by one thread at a time. */
  private val addressesInFlight: ConcurrentHashMap[String, CompletableFuture[Option[URI]]] = ConcurrentHashMap()
  /** Page downloads in progress, by URL, so that each URL is downloaded by one thread at a time. */
  private val pagesInFlight: ConcurrentHashMap[String, CompletableFuture[Option[Page]]] = ConcurrentHashMap()
  /** Runs each download in its own virtual thread, so that it can be abandoned on timeout. */
  private lazy val downloadExecutor: ExecutorService = Executors.newVirtualThreadPerTaskExecutor()
  private val nextRequest: mutable.Map[String, Long] = mutable.Map()

  /**
   * Compares every original URL with every current URL.
   *
   * The offline layer runs on all pairs first; the network layers run only
   * when it decides no pair as the same document.
   *
   * @param originalUrls URLs of the original document
   * @param currentUrls URLs of the current document
   * @return {@code yes} when any pair is the same document; otherwise
   *         {@code no} when any pair is decided as different; otherwise
   *         {@code undefined}
   */
  def status(originalUrls: Seq[String], currentUrls: Seq[String]): SimilarityStatus =
    val pairs: Seq[(String, String)] = for original <- originalUrls; current <- currentUrls yield (original, current)
    val offline: Seq[SimilarityStatus] = pairs.map((original, current) => offlineStatus(original, current))

    if offline.contains(yes) then yes
    else
      val statuses: LazyList[SimilarityStatus] = pairs.zip(offline).to(LazyList).map:
        case ((original, current), `undefined`) => onlineStatus(original, current)
        case (_, decided) => decided

      if statuses.contains(yes) then yes
      else if statuses.contains(no) then no
      else undefined

  /**
   * Layer 1: compares the identifiers written in the URLs (DOI, SciELO pid,
   * SciELO article id), without network access.
   *
   * @param original URL of the original document
   * @param current URL of the current document
   * @return decision of the first identifier kind found in both URLs, or
   *         {@code undefined} when they share none
   */
  private[dd] def offlineStatus(original: String, current: String): SimilarityStatus =
    compareIdentifiers(urlIdentifiers(original), urlIdentifiers(current))

  /**
   * Layers 2 to 4: downloads both URLs and compares the final address, then
   * the identifiers of the URLs and page metadata, then the contents.
   *
   * @param original URL of the original document
   * @param current URL of the current document
   * @return {@code yes} or {@code no} from the first decisive layer;
   *         {@code undefined} when a download fails or nothing decides
   */
  private def onlineStatus(original: String, current: String): SimilarityStatus =
    (page(original), page(current)) match
      case (Some(originalPage), Some(currentPage)) =>
        if originalPage.finalUrl == currentPage.finalUrl then yes
        else
          compareIdentifiers(urlIdentifiers(original) ++ originalPage.identifiers,
                             urlIdentifiers(current) ++ currentPage.identifiers) match
            case `undefined` => compareContents(originalPage, currentPage)
            case decided => decided
      case _ => undefined

  /**
   * Layer 4: identical bodies or similar visible text.
   *
   * @param original page of the original URL
   * @param current page of the current URL
   * @return {@code yes} for equal body hashes or text similarity of at least
   *         {@code MinTextSimilarity}; {@code undefined} when a page has no
   *         text (not HTML); {@code no} otherwise
   */
  private def compareContents(original: Page, current: Page): SimilarityStatus =
    if original.bodyHash == current.bodyHash then yes
    else if original.shingles.isEmpty || current.shingles.isEmpty then undefined
    else if jaccard(original.shingles, current.shingles) >= MinTextSimilarity then yes
    else no

  /**
   * Compares identifiers in the priority order of {@code IdentifierKinds}:
   * the first kind present on both sides decides.
   *
   * @param original identifiers of the original document
   * @param current identifiers of the current document
   * @return {@code yes} when that identifier is equal, {@code no} when it
   *         differs, {@code undefined} when no kind is shared
   */
  private def compareIdentifiers(original: Identifiers, current: Identifiers): SimilarityStatus =
    IdentifierKinds.find(kind => original.contains(kind) && current.contains(kind)) match
      case Some(kind) => if original(kind) == current(kind) then yes else no
      case None => undefined

  /**
   * Reads the identifiers written in a URL.
   *
   * An ahead-of-print SciELO pid is ignored, because the article receives a
   * new pid when it is published in an issue.
   *
   * @param url URL as stored in the document
   * @return "doi" (any host), "scielo_pid" and "scielo_aid" (SciELO hosts
   *         only); empty for an invalid URL
   */
  private[dd] def urlIdentifiers(url: String): Identifiers =
    Try(URI.create(fetchUrl(url))).toOption.filter(_.getHost != null) match
      case None => Map.empty
      case Some(uri) =>
        val host: String = uri.getHost.toLowerCase(java.util.Locale.ROOT)
        val decoded: String = UrlsComparator.cleanUrl(url)
        val doi: Option[String] = extractDoi(decoded)
        val scielo: Boolean = host.contains("scielo")
        val pid: Option[String] =
          if scielo then queryParameters(uri).get("pid").map(_.trim.toUpperCase(java.util.Locale.ROOT)).filter(isRegularPid)
          else None
        val articleId: Option[String] =
          if scielo then ScieloArticleRegex.findFirstMatchIn(Option(uri.getPath).getOrElse("")).map(_.group(1))
          else None

        doi.map("doi" -> _).toMap ++ pid.map("scielo_pid" -> _) ++ articleId.map("scielo_aid" -> _)

  /**
   * Indicates whether a SciELO pid is well formed and not ahead of print.
   *
   * @param pid upper-case pid, such as "S0034-89102020000100201"
   * @return false for a malformed pid or issue order "0050"
   */
  private def isRegularPid(pid: String): Boolean =
    pid match
      case ScieloPidRegex(issue) => issue != AheadOfPrintIssue
      case _ => false

  /**
   * Returns the URL that is downloaded: the cleaned URL without fragment.
   *
   * @param url URL as stored in the document
   * @return URL ready to be requested
   */
  private[dd] def fetchUrl(url: String): String =
    UrlsComparator.cleanUrl(url).takeWhile(_ != '#')

  /**
   * Normalizes an address for comparison: no scheme, lower-case host without
   * {@code www.}, no default port, no trailing slash and sorted query
   * parameters, except the language and tracking ones ({@code utm_*} included).
   *
   * @param uri address to normalize
   * @return text such as "example.org/a/b?id=1"
   */
  private[dd] def normalizeUrl(uri: URI): String =
    val host: String = Option(uri.getHost).getOrElse("").toLowerCase(java.util.Locale.ROOT).stripPrefix("www.")
    val port: String = if uri.getPort < 0 || uri.getPort == 80 || uri.getPort == 443 then "" else s":${uri.getPort}"
    val path: String = Option(uri.getPath).getOrElse("").stripSuffix("/")
    val query: String = queryParameters(uri).toSeq
      .filterNot((key, _) => IgnoredParameters.contains(key) || key.startsWith("utm_"))
      .sorted
      .map((key, value) => if value.isEmpty then key else s"$key=$value")
      .mkString("&")

    s"$host$port$path${if query.isEmpty then "" else s"?$query"}"

  /**
   * Parses the query parameters of a URI (decoded by {@link URI#getQuery}).
   *
   * @param uri address to read
   * @return trimmed values by lower-case name; the last of a repeated name wins
   */
  private def queryParameters(uri: URI): Map[String, String] =
    Option(uri.getQuery).toSeq
      .flatMap(_.split("&"))
      .filter(_.nonEmpty)
      .map(_.split("=", 2))
      .map(parts => parts(0).trim.toLowerCase(java.util.Locale.ROOT) -> parts.lift(1).getOrElse("").trim)
      .toMap

  /**
   * Extracts the first DOI of a text.
   *
   * @param text text that may contain a DOI, such as a URL
   * @return the DOI in lower case, without trailing ".,;:)]}", or None
   */
  private[dd] def extractDoi(text: String): Option[String] =
    DoiRegex.findFirstMatchIn(text)
      .map(_.group(1).reverse.dropWhile(".,;:)]}".contains(_)).reverse.toLowerCase(java.util.Locale.ROOT))

  /**
   * Returns the address a URL ends at after following its redirects.
   *
   * @param url URL as stored in the document
   * @return final address, or {@code None} when the URL is invalid,
   *         unreachable, does not answer with a 2xx status or ends at the
   *         root of a site
   */
  def finalUri(url: String): Option[URI] =
    val key: String = fetchUrl(url)
    // A page already analysed also knows its final address.
    Option(cache.get(key)).map(_.finalUri)
      .orElse(cached(key, addresses, addressesInFlight)(download(_, readBody = false).map(_.finalUri)))

  /**
   * Downloads a URL, reading its body, and analyses the page (hash, metadata
   * and visible text) for the content layers. Results are cached by URL.
   *
   * @param url URL as stored in the document
   * @return the analysed page, or None when the download failed recently or now
   */
  private[dd] def page(url: String): Option[Page] =
    cached(fetchUrl(url), cache, pagesInFlight):
      download(_, readBody = true).map(response => toPage(response.finalUri, response.contentType, response.body))

  /**
   * Returns the cached value of a URL, or loads it and keeps it in the cache
   * when the load succeeds. A failure is remembered for
   * {@code FailureTtlMillis}: until then the URL is not requested again. The
   * load runs outside any cache lock, so a slow URL does not block requests
   * for other URLs, and is limited to {@code DownloadTimeout}.
   *
   * @param key URL ready to be requested (see {@link fetchUrl})
   * @param store cache of loaded values
   * @param running loads in progress, by URL
   * @param load requests the URL; {@code None} on failure
   * @return the value, or {@code None} when the URL could not be loaded
   */
  private def cached[T](key: String,
                        store: ConcurrentHashMap[String, T],
                        running: ConcurrentHashMap[String, CompletableFuture[Option[T]]])
                       (load: String => Option[T]): Option[T] =
    Option(store.get(key)).orElse:
      if recentFailure(key) then None
      else
        val pending: CompletableFuture[Option[T]] = CompletableFuture()
        Option(running.putIfAbsent(key, pending)) match
          // Another thread is requesting the same URL: wait for its result.
          case Some(other) => Try(other.join()).toOption.flatten
          case None =>
            val result: Option[T] = Try(withDeadline(() => load(key))).toOption.flatten
            // Waiting threads are always released, even when remember fails.
            try remember(key, store, result)
            finally
              running.remove(key, pending)
              pending.complete(result)
            result

  /**
   * Indicates whether the download of a URL failed less than
   * {@code FailureTtlMillis} ago; an expired failure is forgotten.
   *
   * @param key URL ready to be requested
   * @return true while the failure is remembered
   */
  private def recentFailure(key: String): Boolean =
    Option(failures.get(key)).exists: failedAt =>
      if System.currentTimeMillis() - failedAt < FailureTtlMillis then true
      else
        failures.remove(key, failedAt)
        false

  /**
   * Keeps a loaded value in its cache, or the time of the failure. A cache
   * that exceeds {@code MaxCacheSize} entries is emptied first.
   *
   * @param key URL ready to be requested
   * @param store cache of loaded values
   * @param loaded value, or None for a failure
   */
  private def remember[T](key: String, store: ConcurrentHashMap[String, T], loaded: Option[T]): Unit =
    loaded match
      case Some(value) =>
        if store.size > MaxCacheSize then store.clear()
        store.put(key, value)
      case None =>
        if failures.size > MaxCacheSize then failures.clear()
        failures.put(key, System.currentTimeMillis())

  /**
   * Runs a load in a separate virtual thread, waiting at most
   * {@code DownloadTimeout} for the whole of it (connection, retries, body
   * and analysis). On timeout the thread is interrupted and the URL counts
   * as a failure.
   *
   * @param load download and analysis to run
   * @return its result, or None on timeout or error
   */
  private def withDeadline[T](load: () => Option[T]): Option[T] =
    val task: Future[Option[T]] = downloadExecutor.submit((() => load()): Callable[Option[T]])
    try task.get(DownloadTimeout.toMillis, TimeUnit.MILLISECONDS)
    catch
      case _: Exception =>
        task.cancel(true)
        None

  /**
   * Requests a URL, retrying 429 and 5xx answers.
   *
   * @param url URL ready to be requested
   * @param readBody whether the body is read; otherwise it is closed unread
   *                 and only the final address is known
   * @param attempt number of this attempt, starting at 1
   * @return the answer, or {@code None} when the URL is invalid, unreachable,
   *         does not answer with a 2xx status or ends at the root of a site
   */
  private def download(url: String, readBody: Boolean, attempt: Int = 1): Option[Response] =
    val response: Option[HttpResponse[InputStream]] =
      Try(URI.create(url)).toOption.filter(_.getHost != null).flatMap: uri =>
        throttle(uri.getHost.toLowerCase(java.util.Locale.ROOT))
        Try:
          val request: HttpRequest = HttpRequest.newBuilder(uri)
            .timeout(RequestTimeout)
            .header("User-Agent", UserAgent)
            .header("Accept", "text/html,application/xhtml+xml,application/pdf;q=0.9,*/*;q=0.8")
            .GET()
            .build()
          httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream())
        .toOption

    response match
      case Some(resp) if resp.statusCode() / 100 == 2 =>
        val contentType: String = resp.headers().firstValue("Content-Type").orElse("")
        if isSiteRoot(resp.uri()) || !readBody then
          Try(resp.body().close())
          if isSiteRoot(resp.uri()) then None
          else Some(Response(resp.uri(), contentType, Array.emptyByteArray))
        else
          Using(resp.body())(_.readNBytes(MaxBodyBytes)).toOption
            .map(bytes => Response(resp.uri(), contentType, bytes))
      case Some(resp) =>
        Try(resp.body().close())
        if (resp.statusCode() == 429 || resp.statusCode() / 100 == 5) && attempt < MaxAttempts then
          Thread.sleep(RetryDelayMillis * attempt)
          download(url, readBody, attempt + 1)
        else None
      case None => None

  /**
   * Waits so that requests to the same host are at least
   * {@code HostIntervalMillis} apart, reserving the next slot for the caller.
   *
   * @param host lower-case host name
   */
  private def throttle(host: String): Unit =
    val waitMillis: Long = nextRequest.synchronized:
      val now: Long = System.currentTimeMillis()
      val slot: Long = math.max(now, nextRequest.getOrElse(host, now))
      nextRequest(host) = slot + HostIntervalMillis
      slot - now
    if waitMillis > 0 then Thread.sleep(waitMillis)

  /**
   * Indicates whether a URI points to the root (home page) of a site, which
   * never identifies a single document.
   *
   * @param uri address to check
   * @return true for an empty or "/" path without query
   */
  private def isSiteRoot(uri: URI): Boolean =
    val path: String = Option(uri.getPath).getOrElse("")
    (path.isEmpty || path == "/") && Option(uri.getQuery).forall(_.isEmpty)

  /**
   * Builds the page of a downloaded body. Metadata and text are read only
   * from HTML (by Content-Type, or by "<html" in the first 512 bytes when
   * there is none).
   *
   * @param finalUri address reached after redirects
   * @param contentType Content-Type header, or an empty string
   * @param body body, at most {@code MaxBodyBytes}
   * @return page with body hash, normalized address, identifiers and shingles
   */
  private def toPage(finalUri: URI, contentType: String, body: Array[Byte]): Page =
    val bodyHash: String = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body))
    val finalIdentifiers: Identifiers = urlIdentifiers(finalUri.toString)
    val isHtml: Boolean = contentType.toLowerCase(java.util.Locale.ROOT).contains("html") ||
      (contentType.isEmpty && new String(body.take(512), StandardCharsets.ISO_8859_1).toLowerCase(java.util.Locale.ROOT).contains("<html"))

    if !isHtml then Page(finalUri, normalizeUrl(finalUri), finalIdentifiers, Set.empty, bodyHash)
    else
      val html: String = new String(body, charset(contentType, body))
      Page(finalUri, normalizeUrl(finalUri), finalIdentifiers ++ metadataIdentifiers(html, finalUri),
           shingles(visibleText(html)), bodyHash)

  /**
   * Chooses the charset of an HTML body.
   *
   * @param contentType Content-Type header
   * @param body body; its first 4 KB are searched for a meta charset
   * @return charset of the header, else of the page, else UTF-8 (unknown
   *         names are ignored)
   */
  private def charset(contentType: String, body: Array[Byte]): Charset =
    val head: String = new String(body.take(4096), StandardCharsets.ISO_8859_1)
    CharsetRegex.findFirstMatchIn(contentType).orElse(CharsetRegex.findFirstMatchIn(head))
      .flatMap(found => Try(Charset.forName(found.group(1))).toOption)
      .getOrElse(StandardCharsets.UTF_8)

  /**
   * Layer 3: reads the DOI and the canonical address published in the page.
   * A canonical address pointing to the root of a site is ignored.
   *
   * @param html page source
   * @param baseUri final address, used to resolve a relative canonical link
   * @return "doi" from the DOI meta tags, and "canonical" (from
   *         {@code <link rel="canonical">}, else {@code og:url}) together
   *         with the identifiers written in it
   */
  private[dd] def metadataIdentifiers(html: String, baseUri: URI): Identifiers =
    val metas: Seq[Map[String, String]] = MetaTagRegex.findAllIn(html).map(attributes).toSeq
    val links: Seq[Map[String, String]] = LinkTagRegex.findAllIn(html).map(attributes).toSeq

    val doi: Option[String] = metas.iterator
      .filter(meta => meta.get("name").orElse(meta.get("property")).exists(name => DoiMetaNames.contains(name.toLowerCase(java.util.Locale.ROOT))))
      .flatMap(meta => meta.get("content").flatMap(extractDoi))
      .nextOption()
    val canonicalLink: Option[String] = links
      .find(_.get("rel").exists(_.toLowerCase(java.util.Locale.ROOT).split("\\s+").contains("canonical")))
      .flatMap(_.get("href"))
    val ogUrl: Option[String] = metas
      .find(_.get("property").exists(_.equalsIgnoreCase("og:url")))
      .flatMap(_.get("content"))
    val canonical: Option[URI] = canonicalLink.orElse(ogUrl)
      .flatMap(href => Try(baseUri.resolve(UrlsComparator.cleanUrl(href))).toOption)
      .filter(uri => uri.getHost != null && !isSiteRoot(uri))

    canonical.map(uri => urlIdentifiers(uri.toString)).getOrElse(Map.empty) ++
      canonical.map(uri => "canonical" -> normalizeUrl(uri)) ++
      doi.map("doi" -> _)

  /**
   * Parses the attributes of a tag (quoted or unquoted values).
   *
   * @param tag tag source, such as {@code <meta name="x" content="y">}
   * @return values (HTML entities unescaped) by lower-case attribute name
   */
  private def attributes(tag: String): Map[String, String] =
    AttributeRegex.findAllMatchIn(tag)
      .map(found => found.group(1).toLowerCase(java.util.Locale.ROOT) ->
        unescape(Option(found.group(2)).orElse(Option(found.group(3))).getOrElse(found.group(4))))
      .toMap

  /**
   * Layer 4: visible text of a page, without scripts, styles, noscript,
   * templates, comments and tags.
   *
   * @param html page source
   * @return text with entities unescaped; removed parts become spaces
   */
  private[dd] def visibleText(html: String): String =
    unescape(TagRegex.replaceAllIn(InvisibleRegex.replaceAllIn(html, " "), " "))

  /**
   * Hashes of the word 3-shingles of a text, ignoring case, accents and
   * punctuation.
   *
   * @param text visible text
   * @return hash codes of every run of three consecutive words (a text with
   *         fewer words gives one shingle); empty for a text without words
   */
  private[dd] def shingles(text: String): Set[Int] =
    val words: Seq[String] = Tools.foldText(text)
      .split("[^\\p{L}\\p{N}]+")
      .toSeq
      .filter(_.nonEmpty)

    if words.isEmpty then Set.empty
    else words.sliding(3).map(_.mkString(" ").hashCode).toSet

  /**
   * Jaccard similarity of two non-empty shingle sets.
   *
   * @param left shingles of the first page
   * @param right shingles of the second page
   * @return size of the intersection over size of the union
   */
  private def jaccard(left: Set[Int], right: Set[Int]): Double =
    left.intersect(right).size.toDouble / left.union(right).size

  /**
   * Unescapes numeric (decimal and hexadecimal) HTML entities and amp, lt,
   * gt, quot, apos and nbsp; other entities are kept.
   *
   * @param text HTML text
   * @return text with the entities replaced
   */
  private def unescape(text: String): String =
    EntityRegex.replaceAllIn(text, found =>
      val entity: String = found.group(1)
      val replacement: String =
        if entity.startsWith("#x") || entity.startsWith("#X") then
          Try(new String(Character.toChars(Integer.parseInt(entity.drop(2), 16)))).getOrElse(found.matched)
        else if entity.startsWith("#") then
          Try(new String(Character.toChars(entity.drop(1).toInt))).getOrElse(found.matched)
        else
          entity match
            case "amp" => "&"
            case "lt" => "<"
            case "gt" => ">"
            case "quot" => "\""
            case "apos" => "'"
            case "nbsp" => " "
            case _ => found.matched
      Regex.quoteReplacement(replacement))
