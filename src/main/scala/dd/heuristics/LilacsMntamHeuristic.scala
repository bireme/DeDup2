package dd.heuristics

import dd.interfaces.{CompResult, Document, Heuristics}
import dd.tools.Util
import dd.tools.Util.*

/** LILACS/MNTam duplicate rule (analytics of monographs: chapters, parts). */
class LilacsMntamHeuristic extends Heuristics:
  /**
   * Classifies a pair by three criteria: initial page similar ({@code yes}),
   * publication year present and equal, and author score at least 0.8.
   * The pair is rejected outright when both the author and the initial page
   * scores are zero. When both the title and the monographic title are
   * identical (score 1.0), two criteria are enough; otherwise all three are
   * required.
   *
   * @param doc candidate document of the pair; null is never duplicated
   * @param results comparator results for the pair
   * @return true when the pair is duplicated
   */
  override def isDuplicated(doc: Document, results: Seq[CompResult]): Boolean =
    if doc == null then false
    else
      val titleComp: Double = Util.similarity(results, "title")
      val titleMonographicComp: Double = Util.similarity(results, "title_monographic")
      val authorComp: Double = Util.similarity(results, "author")
      val authorAndPageScoresAreZero: Boolean =
        results.find(_.fieldName == "author").exists(_.similarity ~= 0.0) &&
          results.find(_.fieldName == "initial_page").exists(_.similarity ~= 0.0)
      val year: (String, String) = Util.values(results, "publication_year")
      val authorMatch: Boolean = authorComp >= 0.8
      val matchingFields: Int = Seq(
        // The comparator result, with the regex already applied ("012" and
        // "12" are the same page), instead of the raw text.
        Util.isSimilar(results, "initial_page"),
        equalAndPresent(year._1, year._2),
        authorMatch
      ).count(identity)

      if authorAndPageScoresAreZero then false
      else if titleComp ~= 1.0 then
        if titleMonographicComp ~= 1.0 then
          matchingFields >= 2
        else matchingFields == 3
      else matchingFields == 3
