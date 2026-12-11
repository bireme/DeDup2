package dd.comparators

import dd.tools.StringSimilarity.LevenshteinJaccard
import dd.tools.Tools

/**
 * Comparator that combines character-level Levenshtein similarity with
 * word-level Jaccard similarity ({@code 0.6 * Levenshtein + 0.4 * Jaccard},
 * see {@link LevenshteinJaccard.score}), so both small typos and reordered
 * words are tolerated.
 *
 * @param fieldName document field compared
 * @param normalize true to fold the text and replace non-alphanumerics with spaces
 * @param minSimilarity lowest combined score (0.0 to 1.0) considered similar
 */
class LevenshteinJaccardComparator(fieldName: String,
                                   normalize: Boolean,
                                   minSimilarity: Double)
    extends StringSimilarityComparator[String](fieldName, normalize, minSimilarity):
  protected val comparatorName: String = "LevenshteinJaccardComparator"

  /**
   * Normalizes text while preserving word boundaries for the Jaccard component.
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
   * Calculates the weighted combined similarity for two prepared values.
   *
   * @param left first prepared value
   * @param right second prepared value
   * @return weighted similarity score
   */
  protected def similarity(left: String, right: String): Double =
    LevenshteinJaccard.score(left, right)
