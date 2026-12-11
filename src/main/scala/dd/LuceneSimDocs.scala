package dd

import scala.util.Try

import dd.configurators.ConfMain.{ConfiguredReporter, SimilarDocsConfig}
import dd.finders.LuceneDocsFinder
import dd.interfaces.{Comparator, DocsProducer, Document, Reporter}

/**
 * Convenience wrapper around `SimilarDocs` configured for a Lucene index.
 *
 * This class wires the Lucene-specific finder with the shared similarity
 * pipeline so callers can instantiate the comparison flow directly from Lucene
 * configuration parameters without assembling a JSON file.
 *
 * @param luceneIndex path of the Lucene index searched for candidates
 * @param filters comparators applied to every candidate
 * @param reporters destinations of the compared pairs
 * @param auxQuery optional extra query the candidates must match
 * @param maxDocs maximum candidates per source; the finder default when None
 * @param otherFields extra fields written by every reporter
 * @param searchField indexed field searched with the source's value
 * @param minSimilarity lowest Levenshtein-Jaccard similarity between the
 *                      search fields of the source and of a candidate
 */
class LuceneSimDocs(luceneIndex: String,
                    filters: Seq[Comparator],
                    reporters: Seq[Reporter],
                    auxQuery: Option[String],
                    searchField: String,
                    maxDocs: Option[Int],
                    otherFields: Seq[String],
                    minSimilarity: Double = 0.0):
  private val delegate: SimilarDocs = new SimilarDocs(
    SimilarDocsConfig(
      producer = new DocsProducer:
        /** Returns no source documents because this wrapper receives one directly. */
        override def getDocuments: Iterator[Document] = Iterator.empty,
      finder = new LuceneDocsFinder(luceneIndex, searchField, minSimilarity),
      comparators = filters,
      reporters = reporters.map(reporter => ConfiguredReporter(reporter, otherFields)),
      auxQuery = auxQuery,
      maxDocs = maxDocs
    )
  )

  /**
   * Searches, compares and reports the candidates of one source document.
   *
   * @param originalDoc source document; must have a value in {@code searchField}
   * @return failure when the search or a reporter fails
   */
  def processSimilars(originalDoc: Document): Try[Unit] =
    delegate.processSimilars(originalDoc)

  /**
   * Closes the Lucene index and the reporters.
   * @return the first failure while closing
   */
  def close(): Try[Unit] =
    delegate.close()
