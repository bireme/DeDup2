package dd.comparators

import scala.util.matching.Regex

import dd.interfaces.{CompResult, Comparator, Document, SimilarityStatus}
import dd.tools.Tools

/**
 * Comparator that extracts a value from each occurrence of a field with a
 * regular expression and compares the extracted values.
 *
 * Each occurrence (values of the field, also split by {@code occSeparator})
 * is folded (lower case, no accents, see {@link Tools.foldText}) and the
 * first match of {@code regex} in it is rewritten with {@code compString}
 * (which may refer to groups, such as {@code \$1}); the result is normalized
 * when {@code normalize} is true. The regex runs before the normalization,
 * so separators such as "-" are still there: "12-15" gives "12" with the
 * regex {@code e?0*(\d+)}, instead of "1215".
 *
 * The pair is similar ({@code yes}) when the two documents share an
 * extracted value, different ({@code no}) when they do not, and undefined
 * when a document has no extracted value (empty field, or no occurrence
 * matching the regex).
 *
 * @param fieldName document field compared
 * @param normalize true to normalize the extracted values with {@link Tools.normalizeStr}
 * @param regex regular expression searched in each folded occurrence
 * @param compString replacement that builds the compared value from the match
 * @param occSeparator separator of the occurrences inside one field value
 */
class RegexComparator(fieldName: String,
                      normalize: Boolean,
                      regex: String,
                      compString: String,
                      occSeparator: String = "//@//") extends Comparator:
  val fieldSeparator: String = "¦"
  private val re: Regex = regex.r

  /**
   * Compares the values extracted from every occurrence of the field.
   *
   * @param originalDoc source document
   * @param currentDoc candidate document
   * @return score 1 and {@code yes} when the documents share an extracted value,
   *         score 0 and {@code no} when they do not, {@code undefined} when either
   *         has none; the extracted values are reported joined with "¦"
   */
  override def compare(originalDoc: Document,
                       currentDoc: Document): CompResult =
    val oFields: Seq[String] = originalDoc.fields.filter(_._1.equals(fieldName)).map(_._2)
    val cFields: Seq[String] = currentDoc.fields.filter(_._1.equals(fieldName)).map(_._2)
    val oString: String = oFields.map(_.trim).mkString(fieldSeparator)
    val cString: String = cFields.map(_.trim).mkString(fieldSeparator)
    val oValues: Seq[String] = extractedValues(oFields)
    val cValues: Seq[String] = extractedValues(cFields)
    val status: SimilarityStatus =
      if oValues.isEmpty || cValues.isEmpty then SimilarityStatus.undefined
      else if oValues.exists(cValues.contains) then SimilarityStatus.yes
      else SimilarityStatus.no
    val score: Int = if status == SimilarityStatus.yes then 1 else 0

    CompResult("RegexComparator", fieldName, oString, cString, Some(oValues.mkString(fieldSeparator)),
      Some(cValues.mkString(fieldSeparator)), score, status)

  /**
   * Extracts the value of every occurrence of the field.
   *
   * @param fields values of the field
   * @return the non-empty extracted values, without repetitions
   */
  private def extractedValues(fields: Seq[String]): Seq[String] =
    fields
      .flatMap(_.split(Regex.quote(occSeparator)))
      .map(_.trim)
      .filter(_.nonEmpty)
      .flatMap(occurrence => extract(Tools.foldText(occurrence)))
      .map(value => if normalize then Tools.normalizeStr(value) else value)
      .filter(_.nonEmpty)
      .distinct

  /**
   * Rewrites the first match of the regex in a text with {@code compString}.
   *
   * @param text text to search
   * @return the rewritten match, or None when the regex does not match
   */
  private def extract(text: String): Option[String] =
    val matcher = re.pattern.matcher(text)
    if !matcher.find() then None
    else
      // appendReplacement adds the text before the match and then the replacement.
      val builder: java.lang.StringBuilder = java.lang.StringBuilder()
      matcher.appendReplacement(builder, compString)
      Some(builder.substring(matcher.start()))
