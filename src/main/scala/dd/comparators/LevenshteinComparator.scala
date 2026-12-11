package dd.comparators

import dd.tools.StringSimilarity.Levenshtein

/**
 * Comparator based on the Levenshtein edit distance, converted into a
 * similarity between 0.0 and 1.0 relative to the longer string.
 *
 * @param fieldName document field compared
 * @param normalize true to keep only folded letters and digits before comparing
 * @param minSimilarity lowest similarity (0.0 to 1.0) considered similar
 */
class LevenshteinComparator(fieldName: String,
                            normalize: Boolean,
                            minSimilarity: Double)
    extends StringSimilarityComparator[String](fieldName, normalize, minSimilarity):
  protected val comparatorName: String = "LevenshteinComparator"

  /**
   * Uses the normalized value itself as the preprocessed representation.
   *
   * @param value normalized field value
   * @return the same value
   */
  protected def preprocess(value: String): String = value

  /**
   * Calculates normalized Levenshtein similarity for two prepared values.
   *
   * @param left first prepared value
   * @param right second prepared value
   * @return normalized similarity score
   */
  protected def similarity(left: String, right: String): Double =
    Levenshtein.score(left, right)
