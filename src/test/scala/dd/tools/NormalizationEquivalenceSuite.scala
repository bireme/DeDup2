package dd.tools

import java.text.Normalizer
import java.text.Normalizer.Form

import scala.util.Random

/**
 * Checks that the normalizers with precompiled patterns return exactly the same
 * values as straightforward {@code String.replaceAll} implementations of the
 * same rules, and the expected values of the rules themselves.
 */
class NormalizationEquivalenceSuite extends munit.FunSuite:
  private val special: Map[String, String] = Map(
    "ø" -> "o", "ß" -> "ss", "æ" -> "ae", "œ" -> "oe", "ł" -> "l", "đ" -> "d",
    "ð" -> "d", "þ" -> "th", "ħ" -> "h", "ı" -> "i")

  /**
   * Reference folding: lower case, special letters transliterated, NFKD and
   * combining marks removed.
   * @param in text
   * @return folded text
   */
  private def referenceFold(in: String): String =
    val lower = in.toLowerCase(java.util.Locale.ROOT)
    val transliterated = special.foldLeft(lower) { case (text, (from, to)) => text.replace(from, to) }
    Normalizer.normalize(transliterated, Form.NFKD).replaceAll("\\p{M}", "")

  /**
   * Reference of Tools.normalizeStr: folds and keeps only letters and digits.
   * @param in text
   * @return normalized text
   */
  private def referenceNormalizeStr(in: String): String =
    referenceFold(in.trim()).replaceAll("[^\\p{L}\\p{N}]", "")

  /**
   * Reference of Tools.normalizeWordsStr: folds, turns other characters into
   * spaces and collapses whitespace.
   * @param in text
   * @return normalized words separated by one space
   */
  private def referenceNormalizeWordsStr(in: String): String =
    referenceFold(in)
      .replaceAll("[^\\p{L}\\p{N}\\s]", " ")
      .replaceAll("\\s+", " ")
      .trim

  /**
   * Asserts that both normalizers equal their references for a value.
   * @param value text to normalize
   */
  private def assertSame(value: String): Unit =
    assertEquals(Tools.normalizeStr(value), referenceNormalizeStr(value), s"normalizeStr differs for [$value]")
    assertEquals(Tools.normalizeWordsStr(value), referenceNormalizeWordsStr(value),
      s"normalizeWordsStr differs for [$value]")

  test("edge cases match the reference implementation"):
    Seq(
      "", " ", "\t\n\r\f\u000B", " ", "  São   Paulo, Brasil!  ", "Ação-Saúde/2024",
      "é", "ÀÉÎÕÜ ñ ç", "ﬁ ligature", "İstanbul", "ß", "Ω≈ç√∫", "😀 emoji",
      "a\tb\nc", "...", "123-456", "e123",
      "Søren Kierkegaard", "Straße", "Łódź", "Æsop Œuvre", "Þór Ðað", "Здоровье", "Ωμέγα", "ﬁnal x²"
    ).foreach(assertSame)

  test("random strings match the reference implementation"):
    val random: Random = new Random(20261016L)
    val alphabet: IndexedSeq[Char] = "aAzZ09 \t\n.,;-/()áÁãçÇéêíóõúüñ́̃ ßİ".toIndexedSeq
    for _ <- 1 to 20000 do
      assertSame(String.valueOf(Array.fill(random.nextInt(25))(alphabet(random.nextInt(alphabet.length)))))

  test("special letters, other alphabets, ligatures and Turkish I"):
    assertEquals(Tools.normalizeStr("Søren Kierkegaard"), "sorenkierkegaard")
    assertEquals(Tools.normalizeWordsStr("Søren Kierkegaard"), "soren kierkegaard")
    assertEquals(Tools.normalizeStr("Straße"), "strasse")
    assertEquals(Tools.normalizeStr("Łódź"), "lodz")
    assertEquals(Tools.normalizeWordsStr("Æsop, Œuvre"), "aesop oeuvre")
    assertEquals(Tools.normalizeStr("Здоровье"), "здоровье")
    assertEquals(Tools.normalizeWordsStr("Ωμέγα Άλφα"), "ωμεγα αλφα")
    assertEquals(Tools.normalizeStr("ﬁnal"), "final")
    assertEquals(Tools.normalizeStr("İstanbul"), "istanbul")
    assertEquals(Tools.normalizeStr("INFECÇÃO"), "infeccao")

