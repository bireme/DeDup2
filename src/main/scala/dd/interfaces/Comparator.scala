package dd.interfaces

/**
 * Contract implemented by document comparators in the deduplication pipeline.
 *
 * A comparator inspects two documents and returns a structured result
 * describing the compared field values, their computed similarity and the
 * {@link SimilarityStatus} decision. Implementations must be thread safe:
 * the pipeline runs the comparators of a pair in parallel and processes
 * several source documents at the same time.
 */
abstract class Comparator:
  /**
   * Compares the field handled by this comparator in two documents.
   *
   * @param originalDoc source document (the one being checked for duplicates)
   * @param currentDoc candidate document returned by the search
   * @return raw and derived values of both documents, score and status; the
   *         status is {@code undefined} when a value is missing or invalid
   */
  def compare(originalDoc: Document,
              currentDoc: Document): CompResult

  /**
   * Prepares the comparator for a fixed source document.
   *
   * <p>The pipeline compares one source document against many candidates, so
   * comparators may override this method to process the source document only
   * once. The returned comparator must produce exactly the same results as
   * {@code compare(originalDoc, currentDoc)}. The default implementation just
   * delegates to {@code compare}.</p>
   *
   * @param originalDoc source document used in every subsequent comparison
   * @return comparator bound to the source document
   */
  def prepare(originalDoc: Document): PreparedComparator =
    currentDoc => compare(originalDoc, currentDoc)

/** Comparator bound to a source document by {@link Comparator.prepare}. */
trait PreparedComparator:
  /**
   * Compares the bound source document with a candidate document.
   *
   * @param currentDoc candidate document returned by the search
   * @return the same result as {@code Comparator.compare(source, currentDoc)}
   */
  def compare(currentDoc: Document): CompResult
