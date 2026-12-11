package dd.heuristics

import dd.interfaces.SimilarityStatus
import dd.interfaces.SimilarityStatus.*
import dd.interfaces.{CompResult, Document, Heuristics}
import dd.tools.Util.*

/**
 * Identifies LILACS/Sas duplicate pairs with only three fields (schema
 * LILACS_Sas_Three): the title, the journal title (title_serial) and the
 * publication year. Results of any other comparator are ignored.
 */
class LilacsSasHeuristicThree extends Heuristics:
  private val titleField: String = "title"
  private val journalField: String = "title_serial"
  private val yearField: String = "publication_year"

  /**
   * Determines whether the document pair is classified as duplicated.
   *
   * A result is similar ({@code yes}), different ({@code no}) or undefined
   * (a value is empty or invalid, or the comparator is absent from the
   * configuration).
   *
   * The rules:
   *  - Identical titles (similarity 1.0, see {@code ~=}): neither the
   *    journal title nor the year may be different ({@code no}); empty
   *    values are accepted.
   *  - Similar but not identical titles: both the journal title and the
   *    year must be similar ({@code yes}).
   *
   * @param doc candidate document of the pair (not used by the rules)
   * @param results comparator results containing both compared field values
   *                and their similarity scores
   * @return {@code true} when the pair is classified as duplicated;
   *         {@code false} otherwise
   */
  override def isDuplicated(doc: Document,
                            results: Seq[CompResult]): Boolean =
    val journalStatus: SimilarityStatus = getStatus(journalField, results)
    val yearStatus: SimilarityStatus = getStatus(yearField, results)

    if similarity(results, titleField) ~= 1.0 then
      journalStatus != no && yearStatus != no
    else
      journalStatus == yes && yearStatus == yes

  /**
   * Returns the status of the first result for a field.
   *
   * @param fieldName compared field
   * @param results comparator results
   * @return the status of the field result, or {@code undefined} when the
   *         configuration has no comparator for the field
   */
  private def getStatus(fieldName: String,
                        results: Seq[CompResult]): SimilarityStatus =
    results.find(_.fieldName == fieldName).map(_.isSimilar).getOrElse(undefined)
