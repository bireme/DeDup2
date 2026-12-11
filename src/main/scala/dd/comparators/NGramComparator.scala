package dd.comparators

import dd.interfaces.{CompResult, Comparator, Document, SimilarityStatus}
import dd.tools.NGram
import dd.tools.Tools

/**
 * Comparator implementation based on n-gram similarity.
 *
 * This comparator serializes the configured field values, optionally applies
 * normalization, and computes an n-gram similarity score to determine whether
 * the compared documents satisfy the configured matching threshold.
 *
 * @param fieldName document field compared
 * @param normalize true to keep only folded letters and digits before comparing
 * @param minSimilarity lowest n-gram score (at most 1.0) considered similar
 */
class NGramComparator(fieldName: String,
                      normalize: Boolean,
                      minSimilarity: Double) extends Comparator:
  require(minSimilarity <= 1.0)

  val fieldSeparator: String = "¦"
  
  /**
   * Joins the trimmed field values of each document with "¦", optionally
   * normalizes them and scores them with {@link NGram.score}.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @return {@code yes}/{@code no} against {@code minSimilarity}, or score 0 and
   *         {@code undefined} when either (normalized) value is empty
   */
  override def compare(originalDoc: Document,
                       currentDoc: Document): CompResult =
    val oFields: Seq[String] = originalDoc.fields.filter(_._1.equals(fieldName)).map(_._2)
    val cFields: Seq[String] = currentDoc.fields.filter(_._1.equals(fieldName)).map(_._2)
    val oString: String = oFields.map(_.trim).mkString(fieldSeparator)
    val cString: String = cFields.map(_.trim).mkString(fieldSeparator)
    val oString2: String = if normalize then Tools.normalizeStr(oString) else oString
    val cString2: String = if normalize then Tools.normalizeStr(cString) else cString
    val originalEmpty: Boolean = oString2.isEmpty
    val currentEmpty: Boolean = cString2.isEmpty
    val score: Double =
      if originalEmpty || currentEmpty then 0.0
      else NGram.score(oString2, cString2)
    val status: SimilarityStatus =
      if originalEmpty || currentEmpty then SimilarityStatus.undefined
      else if score >= minSimilarity then SimilarityStatus.yes
      else SimilarityStatus.no

    CompResult("NGramComparator", fieldName, oString, cString, Some(oString2), Some(cString2), score,
        status)
