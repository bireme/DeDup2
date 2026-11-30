package dd.comparators

import dd.interfaces.{CompResult, Comparator, Document, PreparedComparator, SimilarityStatus}
import dd.tools.StringSimilarity.DiceCoefficient
import dd.tools.StringSimilarity.DiceCoefficient.Bigrams
import org.apache.commons.csv.CSVFormat

import java.io.StringReader
import java.text.Normalizer
import java.text.Normalizer.Form
import java.util.regex.Pattern
import scala.jdk.CollectionConverters.*
import scala.io.Source
import scala.util.{Failure, Success, Try, Using}

/**
 * Comparator specialized in matching author lists with normalization.
 *
 * The implementation expands author occurrences, normalizes naming variants,
 * and then compares the author sequences using similarity heuristics tailored
 * to abbreviated names and reordered author strings.
 *
 * The lists are similar when their sizes are compatible (see
 * {@link AuthorsComparator.compatibleSizes}) and every author of the shorter
 * list has a similar author in the other list, except for at most
 * {@link AuthorsComparator.maxUnmatchedAuthors} of them (one when the shorter
 * list has four or more authors).
 *
 * An empty author string, or one that only says the author is anonymous
 * ("Anon", "Anón", "Anónimo", ignoring case and accents), gives
 * {@code undefined}: the author is unknown, not different.
 *
 * A name without a comma is taken as an institution (personal names are
 * written "Surname, Given names"). Two institutions are compared by their
 * words (see {@link AuthorsComparator.wordSimilarity}), because institutions
 * often differ in a single word ("Sociedad de Biología Celular de Chile" and
 * "Sociedad de Genética de Chile") that the character comparison of personal
 * names does not weigh enough. When only one of the names has a comma, the
 * personal-name comparison is kept.
 */
class AuthorsComparator(fieldName: String,
                        occSeparator: String = "//@//") extends Comparator:
  private val shortNameSimilarityThreshold: Double = 0.4
  private val generalSimilarityThreshold: Double = 0.5

  // Patterns and CSV format built once: authors are extracted for every compared document.
  private val occSeparatorPattern: Pattern = Pattern.compile(Pattern.quote(occSeparator))
  private lazy val spacedOccSeparatorPattern: Pattern = Pattern.compile(s" *$occSeparator *")
  private val semicolonFormat: CSVFormat = CSVFormat.Builder.create().setDelimiter(';').setTrim(true).get()

  /**
   * Normalized author name with the values reused by every comparison.
   *
   * @param name normalized author name
   * @param bigrams precomputed Dice bigrams of {@code name}
   * @param isShortName whether the name has exactly two space-separated words
   * @param isInstitution whether the raw name has no comma (an institution)
   * @param words significant words of the name, used to compare institutions
   */
  private case class Author(name: String,
                            bigrams: Bigrams,
                            isShortName: Boolean,
                            isInstitution: Boolean,
                            words: Seq[String])

  /**
   * Authors of one document.
   *
   * @param joined raw author names joined by the occurrence separator
   * @param authors normalized authors
   */
  private case class Authors(joined: String, authors: Seq[Author])

  /**
   * Prepares the comparator for a source document, extracting its authors once.
   *
   * @param originalDoc source document used in every subsequent comparison
   * @return comparator bound to the source document
   */
  override def prepare(originalDoc: Document): PreparedComparator =
    val original: Authors = documentAuthors(originalDoc)
    currentDoc => compareAuthors(original, documentAuthors(currentDoc))

  /**
   * Compares the input documents and returns the comparison result.
   *
   * @param originalDoc source document used in the comparison
   * @param currentDoc candidate document being evaluated
   * @return comparison result describing the evaluated documents
   */
  override def compare(originalDoc: Document,
                       currentDoc: Document): CompResult =
    prepare(originalDoc).compare(currentDoc)

  /**
   * Compares the authors of two documents.
   *
   * @param original authors of the source document
   * @param current authors of the candidate document
   * @return comparison result describing the evaluated documents
   */
  private def compareAuthors(original: Authors,
                             current: Authors): CompResult =
    /**
     * Builds a comparison result for the current author sets.
     *
     * @param score score assigned to the generated comparison result
     * @param status final similarity status for the generated comparison result
     * @return comparison result created for the current author sets
     */
    def buildResult(score: Int,
                    status: SimilarityStatus): CompResult =
      CompResult("AuthorsComparator", fieldName, original.joined, current.joined, None, None, score, status)

    if AuthorsComparator.isEmptyAuthors(original.joined) || AuthorsComparator.isEmptyAuthors(current.joined) then
      buildResult(score = 0, status = SimilarityStatus.undefined)
    else
      val oriSeq: Seq[Author] = original.authors
      val curSeq: Seq[Author] = current.authors
      val (fromSeq, toSeq) = if oriSeq.length <= curSeq.length then (oriSeq, curSeq) else (curSeq, oriSeq)

      if !AuthorsComparator.compatibleSizes(fromSeq.length, toSeq.length) then
        buildResult(score = 0, status = SimilarityStatus.no)
      else
        // Authors of the shorter list without a similar author in the other
        // list; counting stops as soon as the limit is exceeded.
        val maxUnmatched: Int = AuthorsComparator.maxUnmatchedAuthors(fromSeq.length)
        val unmatched: Int = fromSeq.iterator.filterNot(existSimilar(_, toSeq)).take(maxUnmatched + 1).size
        val isSimilar: Boolean = unmatched <= maxUnmatched
        val status = if isSimilar then SimilarityStatus.yes else SimilarityStatus.no
        buildResult(score = if isSimilar then 1 else 0, status = status)

  /**
   * Extracts the raw and normalized authors of a document.
   *
   * @param document document that provides the input values
   * @return authors of the document
   */
  private def documentAuthors(document: Document): Authors =
    val (rawAuthors, normalizedAuthors) = getAuthors(fieldName, document)
    val authors: Seq[Author] = rawAuthors.zip(normalizedAuthors).map:
      (raw, name) => toAuthor(name, isInstitution = !raw.contains(','))
    Authors(rawAuthors.mkString(occSeparator), authors)

  /**
   * Precomputes the comparison values of a normalized author name.
   *
   * @param name normalized author name
   * @param isInstitution whether the raw name has no comma
   * @return author with its precomputed values
   */
  private def toAuthor(name: String,
                       isInstitution: Boolean): Author =
    Author(name, DiceCoefficient.bigrams(name), name.split(" ").length == 2, isInstitution,
      if isInstitution then AuthorsComparator.significantWords(name) else Seq.empty)

  /**
   * Extracts and normalizes the authors stored in the selected field.
   *
   * @param fieldName field name associated with the operation
   * @param document document that provides the input values
   * @param fixOccSeparator whether occurrence separators should be normalized before splitting
   * @return raw and normalized author sequences
   */
  private def getAuthors(fieldName: String,
                         document: Document,
                         fixOccSeparator: Boolean = true): (Seq[String], Seq[String]) =
    val originalAuthors: Seq[String] = document.fields.collect:
      case (`fieldName`, value) => value

    val rawAuthors: Seq[String] =
      if fixOccSeparator then originalAuthors.flatMap(author => getAuthors(author, occSeparator))
      else originalAuthors.flatMap(spacedOccSeparatorPattern.split(_).toSeq)

    val normalizedAuthors: Seq[String] = rawAuthors.map(normalizeAuthorName)

    (rawAuthors, normalizedAuthors)

  /** Extracts normalized author names from a document field. */
  private def getAuthors(field: String,
                         authorSeparator: String): Seq[String] =
    if field.isEmpty then Seq[String]()
    else if field.contains(authorSeparator) then occSeparatorPattern.split(field).toSeq // line already processed
    else if field.contains(";") then separateBySemicolon(field)
    else Seq(field.trim)

  /**
   * Splits an author field into non-empty semicolon-separated values.
   *
   * @param field author field value
   * @return non-empty author values
   */
  private def separateBySemicolon(field: String): Seq[String] =
    semicolonFormat.parse(new StringReader(field)).asScala.head.asScala.toSeq.map(_.trim)

  /**
   * Normalizes an author name for comparison.
   *
   * @param author author value to inspect
   * @return normalized author value
   */
  private def normalizeAuthorName(author: String): String =
    val trimmedName: String = AuthorsComparator.RepeatedSpaces.matcher(author).replaceAll(" ").trim
    val invertedName: Array[String] = AuthorsComparator.Comma.split(trimmedName, 2)
    val orderedName: String = (if invertedName.length == 2 then invertedName.reverse else invertedName).mkString(" ")

    AuthorsComparator.Diacritics.matcher(Normalizer.normalize(orderedName.toLowerCase(), Form.NFD))
      .replaceAll("")
      .replace(".", "")

  /**
   * Checks whether an equivalent author exists in the given sequence.
   *
   * @param author author value to inspect
   * @param others candidate values checked against the input author
   * @return true when an equivalent author is found, false otherwise
   */
  private def existSimilar(author: Author,
                           others: Seq[Author]): Boolean =
    others.exists(isSimilar(_, author))

  /**
   * Checks whether the provided values should be considered similar.
   *
   * @param author1 first author value to compare
   * @param author2 second author value to compare
   * @return true when the provided values are considered similar, false otherwise
   */
  private def isSimilar(author1: Author,
                        author2: Author): Boolean =
    if author1.isInstitution && author2.isInstitution then
      AuthorsComparator.wordSimilarity(author1.name, author1.words, author2.name, author2.words) >=
        AuthorsComparator.InstitutionSimilarityThreshold
    else isPersonSimilar(author1, author2)

  /**
   * Checks whether two personal names should be considered similar,
   * comparing their characters (Dice coefficient of bigrams).
   *
   * @param author1 first author value to compare
   * @param author2 second author value to compare
   * @return true when the provided values are considered similar, false otherwise
   */
  private def isPersonSimilar(author1: Author,
                              author2: Author): Boolean =
    val similarity: Double = getSimilarity(author1, author2)
    val name1: String = author1.name
    val name2: String = author2.name
    val hasCompatibleInitial: Boolean = name1.nonEmpty && name2.nonEmpty && name1.head == name2.head
    val bothAreShortNames: Boolean = author1.isShortName && author2.isShortName

    (name1.isEmpty && name2.isEmpty) ||
      (hasCompatibleInitial && bothAreShortNames && similarity >= shortNameSimilarityThreshold) ||
      similarity >= generalSimilarityThreshold

  /**
   * Returns the similarity score for the provided values.
   *
   * @param author1 first value to compare
   * @param author2 second value to compare
   * @return similarity score for the provided values
   */
  private def getSimilarity(author1: Author,
                            author2: Author): Double =
    if author1.name.isEmpty != author2.name.isEmpty then 0
    else DiceCoefficient.score(author1.bigrams, author2.bigrams)

/**
 * Command-line utility that evaluates author-list similarity line by line.
 *
 * Each input line is expected to contain two author lists separated by `|`,
 * allowing quick manual inspection of cases that are not considered similar by
 * the comparator implementation.
 */
object AuthorsComparator:
  private val RepeatedSpaces: Pattern = Pattern.compile(" {2,}")
  private val Comma: Pattern = Pattern.compile(" *, *")
  private val Diacritics: Pattern = Pattern.compile("[\\p{InCombiningDiacriticalMarks}]")

  /**
   * Author strings used when the authors are unknown (anonymous), in lower
   * case and without accents: "Anon", "Anón" and "Anónimo".
   */
  private val AnonymousAuthors: Set[String] = Set("anon", "anonimo")

  /**
   * Checks whether the authors of a document are unknown: the author string
   * is empty or only "Anon", "Anón" or "Anónimo" (ignoring case, accents and
   * surrounding spaces).
   *
   * @param authors author string of a document
   * @return {@code true} when the authors must be treated as empty
   */
  private[dd] def isEmptyAuthors(authors: String): Boolean =
    val normalized: String = withoutAccents(authors.trim.toLowerCase)
    normalized.isEmpty || AnonymousAuthors.contains(normalized)

  /** Minimum word similarity for two institutions to be the same. */
  private[dd] val InstitutionSimilarityThreshold: Double = 0.8

  /** Minimum Dice similarity for two words to match (tolerates typos). */
  private val WordSimilarityThreshold: Double = 0.8

  /**
   * Function words of English, Spanish, Portuguese and French, in lower case
   * and without accents. They are ignored when institutions are compared.
   */
  private val StopWords: Set[String] = Set(
    // English
    "a", "an", "and", "at", "for", "in", "of", "on", "the", "to",
    // Spanish
    "de", "del", "el", "en", "la", "las", "los", "para", "por", "un", "una", "y", "e", "con",
    // Portuguese
    "da", "das", "do", "dos", "na", "nas", "no", "nos", "o", "os", "as", "com", "em", "um", "uma",
    // French
    "au", "aux", "d", "des", "du", "et", "l", "le", "les", "pour", "sur", "une")

  private val NonWord: Pattern = Pattern.compile("[^\\p{L}\\p{N}]+")

  /**
   * Significant words of a normalized name: split on anything that is not a
   * letter or digit, without function words and repetitions.
   *
   * @param name normalized author name (lower case, without accents)
   * @return significant words, in their original order
   */
  private[dd] def significantWords(name: String): Seq[String] =
    NonWord.split(name).toSeq.filter(word => word.nonEmpty && !StopWords.contains(word)).distinct

  /**
   * Word similarity of two institution names: the fraction of the words of
   * both names that have a matching word in the other name. Two words match
   * when they are equal or their Dice similarity is at least
   * {@code WordSimilarityThreshold}. Names without significant words are
   * similar only when equal.
   *
   * Example: "Sociedad de Biología Celular de Chile" (sociedad, biologia,
   * celular, chile) and "Sociedad de Genética de Chile" (sociedad, genetica,
   * chile): 2 + 2 matching words out of 7, similarity 0.57.
   *
   * @param name1 first normalized name
   * @param words1 significant words of the first name
   * @param name2 second normalized name
   * @param words2 significant words of the second name
   * @return similarity between 0 and 1
   */
  private[dd] def wordSimilarity(name1: String,
                                 words1: Seq[String],
                                 name2: String,
                                 words2: Seq[String]): Double =
    if words1.isEmpty || words2.isEmpty then if name1 == name2 then 1.0 else 0.0
    else
      def matches(word: String, others: Seq[String]): Boolean =
        others.exists(other => other == word || DiceCoefficient.score(word, other) >= WordSimilarityThreshold)
      val matched: Int = words1.count(matches(_, words2)) + words2.count(matches(_, words1))
      matched.toDouble / (words1.length + words2.length)

  /** Lower-case text without accents. */
  private def withoutAccents(text: String): String =
    Diacritics.matcher(Normalizer.normalize(text, Form.NFD)).replaceAll("")

  /**
   * Checks whether two author lists have sizes that allow them to be similar:
   * {@code t1 <= t2 <= ceil(t1 + t1 / 2)}, where {@code t1} is the size of the
   * shorter list. The ceiling is computed with integers, as
   * {@code (3 * t1 + 1) / 2}, to avoid floating-point rounding errors.
   *
   * @param shorterSize number of authors of the shorter list (t1)
   * @param longerSize number of authors of the longer list (t2)
   * @return {@code true} when the longer list has at most 50% more authors
   */
  private[dd] def compatibleSizes(shorterSize: Int, longerSize: Int): Boolean =
    shorterSize <= longerSize && longerSize <= (3 * shorterSize + 1) / 2

  /** Minimum size of the shorter list for one of its authors to be left unmatched. */
  private[dd] val MinAuthorsToTolerateUnmatched: Int = 4

  /**
   * Number of authors of the shorter list that may have no similar author in
   * the other list. Long lists tolerate one unmatched author, which covers a
   * corrupted or misspelled name (for example "hzabethzabethzabeth" for
   * "Romagosa, Elizabeth"); short lists must match completely.
   *
   * @param shorterSize number of authors of the shorter list
   * @return 1 when the shorter list has at least
   *         {@code MinAuthorsToTolerateUnmatched} authors, 0 otherwise
   */
  private[dd] def maxUnmatchedAuthors(shorterSize: Int): Int =
    if shorterSize >= MinAuthorsToTolerateUnmatched then 1 else 0

  /**
   * Prints the command usage information and exits.
   * @return no value; this method terminates the application
   */
  private val usageMessage: String =
    """Identify if two lists of authors are similar. The authors are separated by ';'
      |usage: AuthorsComparator <authorsFileName>
      |where the each line of the file has the following pattern: <author1>;<author2>;...|<authorx1>;<authorx2>;...""".stripMargin

  /**
   * Entry point used when the utility is executed from the command line.
   *
   * @param args command-line arguments received by the utility
   * @return no value; this method delegates to the main workflow
   */
  def main(args: Array[String]): Unit =
    run(args) match
      case Success(_) => ()
      case Failure(exception) => Console.err.println(exception.getMessage)

  /**
   * Executes the command-line workflow for the authors comparator tool.
   *
   * @param args command-line arguments received by the utility
   * @return result of processing the provided input file
   */
  private def run(args: Array[String]): Try[Unit] =
    args.headOption match
      case Some(fileName) =>
        Using(Source.fromFile(fileName)):
          _.getLines().map(_.trim).filter(line => line.nonEmpty && line.head != '#').foreach(processLine)
      case None =>
        Failure(IllegalArgumentException(usageMessage))

  /**
   * Processes one command-line input pair and prints non-similar author lists.
   *
   * @param line input line containing two author lists separated by a pipe
   * @return no value; this method writes diagnostic output when needed
   */
  private def processLine(line: String): Unit =
    line.split("\\|", 2) match
      case Array(left, right) =>
        val originalDoc: Document = Document(Seq("authors" -> left))
        val currentDoc: Document = Document(Seq("authors" -> right))
        val result: CompResult = new AuthorsComparator("authors").compare(originalDoc, currentDoc)

        Option.when(result.isSimilar != SimilarityStatus.yes)(Seq(result.originalField, result.currentField, "")).foreach(_.foreach(println))
      case _ =>
        println(s"Invalid line format: $line")
