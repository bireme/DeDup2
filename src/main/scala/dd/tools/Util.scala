package dd.tools

import scala.util.Try

import dd.interfaces.{CompResult, SimilarityStatus}

/** Shared comparison helpers used by document heuristics. */
object Util:
  /** Tolerance used to absorb floating-point rounding errors in similarity scores. */
  private val Epsilon: Double = 1e-9

  /** Separator between occurrences of a multi-valued field. */
  private val OccSeparator: String = "//@//"

  extension (value: Double)
    /**
     * Compares two floating-point values allowing for rounding errors.
     *
     * @param other value to compare with
     * @return {@code true} when both values differ by less than {@code Epsilon}
     */
    def ~=(other: Double): Boolean = math.abs(value - other) < Epsilon

  /**
   * Returns the similarity score of the first result for a field.
   *
   * @param results comparator results to search
   * @param fieldName comparator field name
   * @return the similarity score, or {@code 0.0} when no result exists
   */
  def similarity(results: Seq[CompResult], fieldName: String): Double =
    results.find(_.fieldName == fieldName).map(_.similarity).getOrElse(0.0)

  /**
   * Returns the raw values of both documents for a field, as stored in the
   * first result for it.
   *
   * @param results comparator results to search
   * @param fieldName comparator field name
   * @return source and candidate raw values, or two empty values when absent
   */
  def values(results: Seq[CompResult], fieldName: String): (String, String) =
    results.find(_.fieldName == fieldName)
      .map(result => (result.originalField, result.currentField))
      .getOrElse(("", ""))

  /**
   * Returns whether the comparator marked the specified field as similar.
   *
   * @param results comparator results to search
   * @param fieldName comparator field name
   * @return {@code true} only when the field result is {@code yes}
   */
  def isSimilar(results: Seq[CompResult], fieldName: String): Boolean =
    results.find(_.fieldName == fieldName)
      .exists(_.isSimilar == SimilarityStatus.yes)

  /**
   * Returns whether the comparator marked the specified field as undefined.
   *
   * @param results comparator results to search
   * @param fieldName comparator field name
   * @return {@code true} only when the field result is {@code undefined}
   */
  def isUndefined(results: Seq[CompResult], fieldName: String): Boolean =
    results.find(_.fieldName == fieldName)
      .exists(_.isSimilar == SimilarityStatus.undefined)


  /**
   * Returns whether the comparator marked the specified field as different.
   *
   * @param results comparator results to search
   * @param fieldName comparator field name
   * @return {@code true} only when the field result is {@code no}; false when
   *         the field has no result
   */
  def isNo(results: Seq[CompResult], fieldName: String): Boolean =
    results.find(_.fieldName == fieldName)
      .exists(_.isSimilar == SimilarityStatus.no)

  /**
   * Returns whether the comparator marked the specified field as similar or undefined.
   *
   * @param results comparator results to search
   * @param fieldName comparator field name
   * @return {@code true} when the field status is {@code yes} or {@code undefined}
   */
  def isSimilarOrUndefined(results: Seq[CompResult], fieldName: String): Boolean =
    results.find(_.fieldName == fieldName)
      .exists(result => result.isSimilar == SimilarityStatus.yes || result.isSimilar == SimilarityStatus.undefined)

  /**
   * Returns whether the URLs of a comparator field point to the same document.
   *
   * @param results comparator results to search
   * @param fieldName comparator field name
   * @return {@code true} only when {@link urlDocumentStatus} is {@code yes}
   */
  def isUrlContentSimilar(results: Seq[CompResult], fieldName: String): Boolean =
    urlDocumentStatus(results, fieldName) == SimilarityStatus.yes

  /**
   * Decides whether the URLs of a comparator field point to the same document,
   * using the layers of {@link UrlIdentity} (URL identifiers, final address
   * after redirects, page metadata and visible text). When a field holds
   * several URLs separated by {@code //@//}, every original URL is compared
   * with every current URL.
   *
   * @param results comparator results to search
   * @param fieldName comparator field name
   * @return {@code yes} (same document), {@code no} (different documents) or
   *         {@code undefined} (field missing or empty, or nothing could decide)
   */
  def urlDocumentStatus(results: Seq[CompResult], fieldName: String): SimilarityStatus =
    results.find(_.fieldName == fieldName) match
      case Some(result) =>
        val originalUrls: Seq[String] = splitUrls(result.originalField)
        val currentUrls: Seq[String] = splitUrls(result.currentField)

        if originalUrls.isEmpty || currentUrls.isEmpty then SimilarityStatus.undefined
        else UrlIdentity.status(originalUrls, currentUrls)
      case None => SimilarityStatus.undefined

  /**
   * Splits a field value into its URL occurrences.
   *
   * @param value field value with occurrences separated by "//@//"; may be null
   * @return trimmed non-empty occurrences
   */
  private def splitUrls(value: String): Seq[String] =
    Option(value).toSeq
      .flatMap(_.split(OccSeparator))
      .map(_.trim)
      .filter(_.nonEmpty)

  /**
   * Parses a similarity read back from a report, after trimming it.
   *
   * @param value similarity as text, e.g. "0.85"
   * @return parsed similarity, or {@code NaN} when the text is not a number
   */
  def parseSimilarity(value: String): Double =
    Try(value.trim.toDouble).getOrElse(Double.NaN)

  /**
   * Compares two values after trimming surrounding whitespace.
   *
   * @param left first value
   * @param right second value
   * @return {@code true} when both normalized values are equal
   */
  def equal(left: String, right: String): Boolean =
    left.trim == right.trim

  /**
   * Determines whether a value is available for comparison.
   *
   * @param value value to inspect
   * @return {@code false} for an empty value or the marker {@code null}
   */
  def present(value: String): Boolean =
    val normalized: String = value.trim
    normalized.nonEmpty && !normalized.equalsIgnoreCase("null")

  /**
   * Checks whether two values are present and equal.
   *
   * @param left first value
   * @param right second value
   * @return {@code true} when neither value is missing and both are equal
   */
  def equalAndPresent(left: String, right: String): Boolean =
    present(left) && present(right) && equal(left, right)

  /**
   * Checks equality when both values are present; absent values do not fail the check.
   *
   * @param left first value
   * @param right second value
   * @return {@code true} when either value is absent or both values are equal
   */
  def equalOrAbsent(left: String, right: String): Boolean =
    if present(left) && present(right) then equal(left, right) else true

  /**
   * Checks whether both values are missing.
   *
   * @param left first value
   * @param right second value
   * @return {@code true} when both values are empty or {@code null}
   */
  def missing(left: String, right: String): Boolean =
    !present(left) && !present(right)
