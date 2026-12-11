package dd.interfaces

/**
 * Decision of a comparator about one field: {@code yes} (similar),
 * {@code no} (different) or {@code undefined} (a value is empty or invalid,
 * so the field neither supports nor contradicts the duplication).
 */
enum SimilarityStatus:
  case yes, no, undefined

/**
 * Immutable comparison result produced by a document comparator.
 *
 * The structure keeps both the original compared values and any derived
 * representations used during matching, together with the numeric similarity
 * score and the final similarity decision.
 *
 * @param name comparator class that produced the result, e.g. "DiceComparator"
 * @param fieldName compared document field
 * @param originalField raw value of the source document (occurrences joined)
 * @param currentField raw value of the candidate document (occurrences joined)
 * @param originalFieldOther value of the source document actually compared
 *                           (normalized or extracted), when the comparator has one
 * @param currentFieldOther value of the candidate document actually compared
 * @param similarity score, usually between 0.0 and 1.0 (0 or 1 for exact comparators)
 * @param isSimilar decision of the comparator for this field
 */
case class CompResult(name: String,
                      fieldName: String,
                      originalField: String,
                      currentField: String,
                      originalFieldOther: Option[String],
                      currentFieldOther: Option[String],
                      similarity: Double,
                      isSimilar: SimilarityStatus)
