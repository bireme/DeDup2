package dd.comparators

import dd.tools.StringSimilarity.Jaccard
import dd.tools.Tools

/**
 * Comparator based on the Jaccard similarity of the sets of distinct words.
 * Word order and repeated words do not affect the score.
 *
 * @param fieldName document field compared
 * @param normalize true to fold the text and replace non-alphanumerics with spaces
 * @param minSimilarity lowest Jaccard similarity (0.0 to 1.0) considered similar
 */
class JaccardComparator(fieldName: String,
                        normalize: Boolean,
                        minSimilarity: Double)
    extends StringSimilarityComparator[String](fieldName, normalize, minSimilarity):
  protected val comparatorName: String = "JaccardComparator"

  /**
   * Normalizes text while preserving word boundaries for Jaccard comparison.
   *
   * @param value field value to normalize
   * @return normalized word-preserving value
   */
  override protected def normalizeValue(value: String): String =
    if normalize then Tools.normalizeWordsStr(value) else value

  /**
   * Uses the normalized value itself as the preprocessed representation.
   *
   * @param value normalized field value
   * @return the same value
   */
  protected def preprocess(value: String): String = value

  /**
   * Calculates word-based Jaccard similarity for two prepared values.
   *
   * @param left first prepared value
   * @param right second prepared value
   * @return Jaccard similarity score
   */
  protected def similarity(left: String, right: String): Double =
    Jaccard.score(left, right)
