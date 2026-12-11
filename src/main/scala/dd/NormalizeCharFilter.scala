package dd

import org.apache.lucene.analysis.tokenattributes.CharTermAttribute
import org.apache.lucene.analysis.{TokenFilter, TokenStream}

/**
 * Token filter that normalizes token text before indexing or searching.
 *
 * The filter applies {@link dd.tools.Tools.foldText} (lower case, special
 * letters transliterated, accents removed), the same base used by the
 * comparators, so indexed and compared texts are normalized alike.
 *
 * @param input token stream whose terms are normalized
 */
class NormalizeCharFilter(input: TokenStream) extends TokenFilter(input):
  private val termAttr: CharTermAttribute = addAttribute(classOf[CharTermAttribute])

  /**
   * Advances to the next token and replaces its text with the folded text.
   * @return true when a token was produced, false at the end of the stream
   */
  override def incrementToken(): Boolean =
    if input.incrementToken() then
      val original: String = termAttr.toString
      val normalized: String = normalizeText(original)

      termAttr.setEmpty().append(normalized)
      true
    else false

  /**
   * Normalizes the token text for indexing.
   *
   * @param text token text to normalize
   * @return normalized token text
   */
  private def normalizeText(text: String): String =
    dd.tools.Tools.foldText(text)
