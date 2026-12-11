package dd.heuristics

import dd.interfaces.{CompResult, Document, Heuristics}
import dd.tools.Util
import dd.tools.Util.*

/**
 * Applies the DIREV duplicate-detection rules to MongoDB documents.
 *
 * <p>For identical series titles, both URLs must be present and equal. For
 * similar titles with a score from {@code 0.7} up to, but excluding, {@code
 * 1.0}, both dates and URLs must be present and equal.</p>
 */
class DirevHeuristic extends Heuristics:
  /**
   * Classifies a pair by the "title" score and the raw "start_date" and
   * "link" values.
   *
   * @param doc candidate document of the pair; null is never duplicated
   * @param results comparator results for the pair
   * @return {@code true} when the links are present and equal and, for titles
   *         that are not identical, the start dates are present and equal too
   */
  override def isDuplicated(doc: Document, results: Seq[CompResult]): Boolean =
    if doc == null then false
    else
      val titleComp: Double = Util.similarity(results, "title")
      val dates: (String, String) = Util.values(results, "start_date")
      val urls: (String, String) = Util.values(results, "link")

      if titleComp ~= 1.0 then equalAndPresent(urls._1, urls._2)
      else equalAndPresent(dates._1, dates._2) && equalAndPresent(urls._1, urls._2)
