package dd.interfaces

import scala.util.Try

/**
 * Contract for components that locate candidate documents for comparison.
 *
 * A finder receives the query extracted from a source document, resolves the
 * matching candidates from some backing store, and exposes them through a
 * `DocsProducer` so the rest of the pipeline can process them lazily.
 */
trait DocsFinder:
  /**
   * Searches the candidate documents similar to a source text.
   *
   * @param searchField indexed field searched
   * @param query text of the source document's search field
   * @param auxQuery optional extra query (e.g. a filter on another field) that
   *                 candidates must also match
   * @param maxDocs maximum number of candidates returned, best first
   * @return producer of the candidates, or a failure when the search fails
   */
  def findDocs(searchField: String,
               query: String,
               auxQuery: Option[String],
               maxDocs: Int = 1000): Try[DocsProducer]

  /**
   * Returns the field this finder searches by default.
   * @return the search field, or None when the finder has no fixed field
   */
  def getSearchField: Option[String]
  
  /**
   * Returns the lowest search score accepted for a candidate.
   * @return the threshold, or None when every hit is accepted
   */
  def getMinSimilarity: Option[Double]

  /**
   * Releases the index or connection used by the finder.
   * @return failure when the resources cannot be closed
   */
  def close(): Try[Unit]
