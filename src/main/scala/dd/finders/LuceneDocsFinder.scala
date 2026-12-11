package dd.finders

import java.io.File
import java.io.StringReader
import java.nio.file.Path

import scala.collection.mutable.ListBuffer
import scala.util.{Failure, Success, Try}

import dd.NGAnalyzer
import dd.interfaces.{DocsFinder, DocsProducer, Document}
import dd.tools.StringSimilarity.LevenshteinJaccard
import dd.tools.Tools
import org.apache.lucene.analysis.TokenStream
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute
import org.apache.lucene.document
import org.apache.lucene.index.DirectoryReader
import org.apache.lucene.index.Term
import org.apache.lucene.queryparser.classic.QueryParser
import org.apache.lucene.search.{BooleanClause, BooleanQuery, ConstantScoreQuery, IndexSearcher, MatchNoDocsQuery, Query, ScoreDoc, TermQuery}
import org.apache.lucene.store.{Directory, FSDirectory}

/**
 * Finder implementation backed by a Lucene index built with {@link NGAnalyzer}.
 *
 * The source text is split into normalized 3-grams (at most 100); a document
 * matches when it shares at least one of them, every shared n-gram counting
 * the same. The ranked hits are then filtered by the Levenshtein-Jaccard
 * similarity between the word-normalized texts of the search field, which
 * must reach {@code minSimilarity}. Hits are converted lazily.
 *
 * @param luceneIndex path of the Lucene index (opened by the constructor)
 * @param searchField indexed field searched and compared
 * @param minSimilarity lowest accepted similarity, from 0.0 to 1.0
 */
class LuceneDocsFinder(luceneIndex: String,
                       searchField: String,
                       minSimilarity: Double) extends DocsFinder:
  require(minSimilarity >= 0.0 && minSimilarity <= 1.0)

  private val indexPath: Path = new File(luceneIndex).toPath
  private val directory: Directory = FSDirectory.open(indexPath)
  private val ireader: DirectoryReader = DirectoryReader.open(directory)
  private val isearcher: IndexSearcher = new IndexSearcher(ireader)
  private val analyzer: NGAnalyzer = new NGAnalyzer()
  private val maxQueryTokens: Int = 100

  /**
   * Searches the candidates of a source text (see {@link findScoredDocs})
   * and returns only their documents.
   *
   * @param searchField indexed field searched
   * @param query text of the source document's search field
   * @param auxQuery optional Lucene query (classic syntax) used as a filter
   * @param maxDocs maximum number of Lucene hits examined
   * @return producer of the accepted candidates, in ranking order
   */
  def findDocs(searchField: String,
               query: String,
               auxQuery: Option[String],
               maxDocs: Int = 1000): Try[DocsProducer] =
    findScoredDocs(searchField, query, auxQuery, maxDocs).map: scored =>
      new DocsProducer:
        /**
         * Returns the accepted candidates; the iterator can be read only once.
         * @return candidate documents in ranking order
         */
        def getDocuments: Iterator[Document] = scored.map(_.document)

  /**
   * Finds the documents that match the given query, keeping the Lucene score
   * and the similarity of the search field used to accept each candidate.
   *
   * @param searchField indexed field searched
   * @param query text of the source document's search field; must not be null
   * @param auxQuery optional Lucene query (classic syntax) used as a filter
   * @param maxDocs maximum number of Lucene hits examined; fewer may be
   *                returned after the similarity filter
   * @return lazily converted candidates, in Lucene ranking order, or a failure
   *         when the auxiliary query cannot be parsed or the search fails
   */
  def findScoredDocs(searchField: String,
                     query: String,
                     auxQuery: Option[String],
                     maxDocs: Int = 1000): Try[Iterator[ScoredDocument]] =
    Try:
      require(query != null)

      val parser: QueryParser = new QueryParser(searchField, analyzer)
      val qur: Query = buildQuery(searchField, query, auxQuery, parser)
      val hits: Array[ScoreDoc] = isearcher.search(qur, maxDocs).scoreDocs
      val normalizedQuery = Tools.normalizeWordsStr(query)

      lazyList(normalizedQuery, hits.iterator).iterator

  /**
   * Builds the search query: the n-gram query, combined with the auxiliary
   * query as a non-scoring filter when there is one.
   *
   * @param searchField indexed field searched
   * @param query source text
   * @param auxQuery optional Lucene query in classic syntax
   * @param parser parser of the auxiliary query
   * @return the Lucene query
   * @throws org.apache.lucene.queryparser.classic.ParseException for an invalid auxiliary query
   */
  private def buildQuery(searchField: String,
                         query: String,
                         auxQuery: Option[String],
                         parser: QueryParser): Query =
    val tokenQuery: Query = buildTokenQuery(searchField, query)

    auxQuery match
      case Some(aqry) =>
        val builder: BooleanQuery.Builder = new BooleanQuery.Builder()
        builder.add(tokenQuery, BooleanClause.Occur.MUST)
        builder.add(parser.parse(aqry), BooleanClause.Occur.FILTER)
        builder.build()
      case None => tokenQuery

  /**
   * Builds a disjunction of the first 100 n-grams of the text, each with a
   * constant score, so the ranking counts shared n-grams.
   *
   * @param searchField indexed field searched
   * @param query source text
   * @return the n-gram query, or a query that matches nothing for a text
   *         without n-grams
   */
  private def buildTokenQuery(searchField: String,
                              query: String): Query =
    val tokens: Seq[String] = analyzedTokens(searchField, query).take(maxQueryTokens)
    if tokens.isEmpty then MatchNoDocsQuery("empty token query")
    else
      val builder: BooleanQuery.Builder = new BooleanQuery.Builder()
      builder.setMinimumNumberShouldMatch(1)

      tokens.foreach: token =>
        builder.add(ConstantScoreQuery(TermQuery(Term(searchField, token))), BooleanClause.Occur.SHOULD)

      builder.build()

  /**
   * Splits a text into the normalized n-grams produced by {@link NGAnalyzer},
   * the same tokens stored in the index.
   *
   * @param searchField field name passed to the analyzer
   * @param value text to tokenize
   * @return n-grams in text order, repetitions included
   */
  private def analyzedTokens(searchField: String,
                             value: String): Seq[String] =
    val stream: TokenStream = analyzer.tokenStream(searchField, StringReader(value))
    val termAttr: CharTermAttribute = stream.addAttribute(classOf[CharTermAttribute])
    val tokens: ListBuffer[String] = ListBuffer.empty[String]

    try
      stream.reset()
      while stream.incrementToken() do
        tokens += termAttr.toString
      stream.end()
      tokens.toSeq
    finally stream.close()

  /**
   * Returns the indexed field given to the constructor.
   * @return the search field, always defined
   */
  def getSearchField: Option[String] = Some(searchField)

  /**
   * Returns the lowest Levenshtein-Jaccard similarity accepted for a candidate.
   * @return the threshold, always defined
   */
  def getMinSimilarity: Option[Double] = Some(minSimilarity)

  /**
   * Closes the index reader and its directory.
   * @return failure when the index cannot be closed
   */
  def close(): Try[Unit] =
    Try:
      ireader.close()
      directory.close()

  /**
   * Lazily loads the hits whose search field reaches {@code minSimilarity},
   * skipping the others. An error while reading the index is printed and
   * ends the list.
   *
   * @param normalizedQuery word-normalized source text
   * @param iterator hits already ranked by Lucene
   * @return lazy list of the accepted candidates
   */
  private def lazyList(normalizedQuery: String,
                       iterator: Iterator[ScoreDoc]): LazyList[ScoredDocument] =
    Try:
      if iterator.hasNext then
        val hit: ScoreDoc = iterator.next()
        val doc: document.Document = ireader.storedFields().document(hit.doc)

        similarity(normalizedQuery, doc.get(searchField)) match
          case Some(value) if value >= minSimilarity =>
            ScoredDocument(Tools.doc2doc(doc), hit.score, value) #:: lazyList(normalizedQuery, iterator)
          case _ => lazyList(normalizedQuery, iterator)
      else LazyList[ScoredDocument]()
    .match
      case Success(ll) => ll
      case Failure(exception) =>
        exception.printStackTrace()
        LazyList[ScoredDocument]()

  /**
   * Computes the similarity between the source query and a candidate value.
   *
   * @param normalizedQuery normalized source query
   * @param candidate candidate field value
   * @return LevenshteinJaccard score, or None when either side is empty
   */
  private def similarity(normalizedQuery: String,
                         candidate: String): Option[Double] =
    val normalizedCandidate = Tools.normalizeWordsStr(Option(candidate).getOrElse(""))
    Option.when(normalizedQuery.nonEmpty && normalizedCandidate.nonEmpty):
      LevenshteinJaccard.score(normalizedQuery, normalizedCandidate)

/**
 * Candidate found by LuceneDocsFinder.
 *
 * @param document stored candidate document
 * @param score Lucene score of the hit
 * @param similarity LevenshteinJaccard similarity of the search field
 */
final case class ScoredDocument(document: Document,
                                score: Float,
                                similarity: Double)
