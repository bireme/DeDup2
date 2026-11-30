package dd.tools

import java.text.Normalizer
import scala.util.matching.Regex

/**
 * Detects the tag that marks a title as a retraction or erratum notice (or
 * the retracted article itself), such as "[RETRACTED ARTICLE]",
 * "[Artigo retratado]", "[Fe de erratas]" or "(Rétractation)".
 *
 * The tag is searched, ignoring case and accents, in English, Spanish,
 * Portuguese and French, only where a tag is written: inside brackets or
 * parentheses, or in a short prefix before a colon ("Retracted: ...", only
 * retraction and erratum words). A keyword in the running text ("Correction
 * of scoliosis", "Erratic ...") is not a tag.
 */
object NoticeTag:
  /** Maximum length of a prefix before a colon that may be a tag. */
  private val MaxPrefixLength: Int = 40

  /**
   * Keywords of a notice tag, on lower-case text without accents:
   *  - retraction: retracted, retraction, retractado/a, retractación,
   *    rétracté(e), rétractation, retratado/a, retratação (and the misspelling
   *    "retrattado");
   *  - withdrawal: withdrawn, retirado/a, retiré(e);
   *  - erratum: erratum, errata, erratas, fe de erratas, corrigendum,
   *    rectification, rectificación, rectificatif, retificação;
   *  - correction: correction, corrección, correção, correctif.
   */
  private val Keywords: Regex =
    ("""\b(retract\w*|retrat(ad|ac)\w*|retratt\w*|withdrawn|retirad[oa]s?|retiree?s?|""" +
      """errat(a|as|um)|corrigend(um|a)|rectifica\w*|retifica\w*|correc(tion|cion|ao|tif)\w*)\b""").r

  /**
   * Keywords accepted in a prefix before a colon: retraction and erratum
   * only. Words such as "correction" or "rectification" start ordinary
   * titles ("Correction of scoliosis: a review").
   */
  private val PrefixKeywords: Regex =
    """\b(retract\w*|retrat(ad|ac)\w*|retratt\w*|withdrawn|errat(a|as|um)|corrigend(um|a))\b""".r

  /** Text inside brackets or parentheses. */
  private val Enclosed: Regex = """[\[(]([^\[\]()]*)[\])]""".r

  /** Short prefix before the first colon. */
  private val Prefix: Regex = """^\s*([^:\[\]()]+):""".r

  private val Diacritics: Regex = """\p{InCombiningDiacriticalMarks}+""".r

  /**
   * Checks whether a title has a retraction or erratum tag.
   *
   * @param title title to inspect
   * @return {@code true} when the title has a notice tag
   */
  def hasTag(title: String): Boolean =
    val text: String = normalize(Option(title).getOrElse(""))
    val enclosed: Iterator[String] = Enclosed.findAllMatchIn(text).map(_.group(1))
    val prefix: Option[String] = Prefix.findFirstMatchIn(text).map(_.group(1)).filter(_.trim.length <= MaxPrefixLength)

    enclosed.exists(segment => Keywords.findFirstIn(segment).nonEmpty) ||
      prefix.exists(segment => PrefixKeywords.findFirstIn(segment).nonEmpty)

  /** Lower-case text without accents. */
  private def normalize(text: String): String =
    Diacritics.replaceAllIn(Normalizer.normalize(text.toLowerCase, Normalizer.Form.NFD), "")
