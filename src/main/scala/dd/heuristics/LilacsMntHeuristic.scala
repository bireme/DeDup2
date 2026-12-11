package dd.heuristics

import dd.interfaces.{CompResult, Document, Heuristics}
import dd.tools.Util.*

/**
 * LILACS/MNT duplicate rule. The title similarity is not checked here: it is
 * already enforced by the search that selected the candidate.
 */
class LilacsMntHeuristic extends Heuristics:
  /**
   * Classifies a pair as duplicated when the comparators marked volume
   * (volume_serial), issue (issue_number), author and monographic pages
   * (pages_monographic) as similar ({@code yes}); an empty or missing field
   * rejects the pair.
   *
   * @param doc candidate document of the pair; null is never duplicated
   * @param results comparator results for the pair
   * @return true when the four fields are similar
   */
  override def isDuplicated(doc: Document, results: Seq[CompResult]): Boolean =
    if doc == null then false
    else
      Seq(
        isSimilar(results, "volume_serial"),
        isSimilar(results, "issue_number"),
        isSimilar(results, "author"),
        isSimilar(results, "pages_monographic")
      ).forall(identity)
