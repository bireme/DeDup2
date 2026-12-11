package dd.interfaces

/**
 * Duplicate-detection rule applied after the comparators: it combines the
 * per-field results of a pair into the final duplicated/not duplicated
 * decision. Pairs it rejects are not reported.
 */
trait Heuristics:
  /**
   * Decides whether a pair is duplicated from its comparator results.
   *
   * @param doc candidate document of the pair; implementations reject null
   * @param results one result per configured comparator, looked up by field name
   * @return true when the pair is classified as duplicated
   */
  def isDuplicated(doc: Document,
                   results: Seq[CompResult]): Boolean
