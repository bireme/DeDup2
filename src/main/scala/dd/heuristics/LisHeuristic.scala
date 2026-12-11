package dd.heuristics

import dd.interfaces.{CompResult, Document, Heuristics}
import dd.tools.Util.*

/**
 * LIS duplicate rule: the candidates found by title similarity are
 * duplicated when their links are the same.
 */
class LisHeuristic extends Heuristics:
  /**
   * Classifies a pair by the raw values of the "link" result only.
   *
   * @param doc candidate document of the pair; null is never duplicated
   * @param results comparator results for the pair
   * @return {@code true} when both links are present (not empty or "null")
   *         and equal after trimming
   */
  override def isDuplicated(doc: Document, results: Seq[CompResult]): Boolean =
    if doc == null then false
    else
      val urls: (String, String) = values(results, "link")
      equalAndPresent(urls._1, urls._2)
