package dd.heuristics

import dd.interfaces.{CompResult, Document, Heuristics}
import dd.tools.Util
import dd.tools.Util.*

/**
 * LILACS/Sas Source rule: detects duplicated journal issues (sources) rather
 * than articles.
 */
class LilacsSasSourceHeuristic extends Heuristics:
  /**
   * Counts how many of ISSN, volume_serial, issue_number and publication_year
   * have raw values present and equal in both documents.
   *
   * @param doc candidate document of the pair; null is never duplicated
   * @param results comparator results for the pair
   * @return {@code true} when at least 3 of the 4 fields match and the journal
   *         titles (title_serial) are identical, or when all 4 match otherwise
   */
  override def isDuplicated(doc: Document, results: Seq[CompResult]): Boolean =
    if doc == null then false
    else
      val titleSerialComp: Double = Util.similarity(results, "title_serial")
      val issn: (String, String) = Util.values(results, "issn")
      val volume: (String, String) = Util.values(results, "volume_serial")
      val issue: (String, String) = Util.values(results, "issue_number")
      val year: (String, String) = Util.values(results, "publication_year")
      val matchingFields: Int = Seq(issn, volume, issue, year)
        .count((left, right) => equalAndPresent(left, right))

      if titleSerialComp ~= 1.0 then
        matchingFields >= 3
      else matchingFields == 4
