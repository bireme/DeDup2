package dd.interfaces

/**
 * Contract for document producers consumed by the comparison pipeline.
 *
 * Implementations expose documents as an `Iterator` so data can be streamed from
 * files, Lucene, or databases without materializing the whole source eagerly.
 */
trait DocsProducer:
  /**
   * Returns the documents of the source. Implementations read the source
   * lazily, so the iterator should be consumed only once.
   * @return lazy iterator of documents
   */
  def getDocuments: Iterator[Document]
