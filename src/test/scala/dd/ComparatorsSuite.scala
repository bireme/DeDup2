package dd

import dd.comparators.{AuthorsComparator, DiceComparator, DoiComparator, ExactComparator, JaccardComparator, LevenshteinComparator, LevenshteinJaccardComparator, NGramComparator, NumberComparator, RegexComparator, UrlsComparator}
import dd.interfaces.{Document, SimilarityStatus}

/**
 * Unit tests of the comparators: normalization, DOI recognition, author
 * lists and institutions, URLs and their equality rules, numbers (Arabic and
 * Roman), regular expressions, and the undefined status for empty fields.
 */
class ComparatorsSuite extends munit.FunSuite:
  test("ExactComparator normalizes values before comparing"):
    val comparator = new ExactComparator("title", normalize = true)
    val left = Document(Seq("title" -> " Sao Paulo "))
    val right = Document(Seq("title" -> "são-paulo"))

    val result = comparator.compare(left, right)

    assertEquals(result.isSimilar, SimilarityStatus.yes)
    assertEquals(result.similarity, 1.0)
    assertEquals(result.originalFieldOther, Some("saopaulo"))
    assertEquals(result.currentFieldOther, Some("saopaulo"))

  test("DoiComparator.isDoi accepts well-formed DOIs, with or without prefix"):
    assert(DoiComparator.isDoi("10.1590/S0034-89102009000100001"))
    assert(DoiComparator.isDoi("  doi: 10.1590/s0034-89102009000100001 "))
    assert(DoiComparator.isDoi("https://doi.org/10.1016/j.jpeds.2019.01.001"))
    assert(DoiComparator.isDoi("http://dx.doi.org/10.1590/abc"))
    assert(!DoiComparator.isDoi(""))
    assert(!DoiComparator.isDoi("value"))
    assert(!DoiComparator.isDoi("10.159/abc"))
    assert(!DoiComparator.isDoi("10.1590"))
    assert(!DoiComparator.isDoi("10.1590/abc def"))
    assert(!DoiComparator.isDoi("https://example.org/10.1590/abc"))

  test("DoiComparator compares DOIs without prefix and ignoring case"):
    val comparator = new DoiComparator("doi")
    /**
     * Compares two raw DOI values with the comparator under test.
     * @param original DOI of the original document
     * @param current DOI of the current document
     * @return comparison result
     */
    def compare(original: String, current: String) =
      comparator.compare(Document(Seq("doi" -> original)), Document(Seq("doi" -> current)))

    val same = compare("https://doi.org/10.1590/ABC", "doi:10.1590/abc")
    assertEquals(same.isSimilar, SimilarityStatus.yes)
    assertEquals(same.similarity, 1.0)
    assertEquals(same.originalField, "https://doi.org/10.1590/ABC")
    assertEquals(same.originalFieldOther, Some("10.1590/abc"))
    assertEquals(same.currentFieldOther, Some("10.1590/abc"))

    val different = compare("10.1590/abc", "10.1590/def")
    assertEquals(different.isSimilar, SimilarityStatus.no)
    assertEquals(different.similarity, 0.0)

    // One shared DOI among several occurrences is enough.
    assertEquals(compare("10.1590/abc //@// 10.1590/def", "10.1590/DEF").isSimilar, SimilarityStatus.yes)
    assertEquals(compare("10.1590/abc //@// 10.1590/def", "10.1590/xyz").isSimilar, SimilarityStatus.no)

  test("DoiComparator gives undefined when a value is not a DOI"):
    val comparator = new DoiComparator("doi")
    /**
     * Compares two raw DOI values with the comparator under test.
     * @param original DOI of the original document
     * @param current DOI of the current document
     * @return comparison result
     */
    def compare(original: String, current: String) =
      comparator.compare(Document(Seq("doi" -> original)), Document(Seq("doi" -> current)))

    // Equal or different, a malformed DOI is neither a similarity nor a difference.
    val equalMalformed = compare("value", "value")
    assertEquals(equalMalformed.isSimilar, SimilarityStatus.undefined)
    assertEquals(equalMalformed.similarity, 0.0)
    assertEquals(equalMalformed.originalFieldOther, None)
    assertEquals(compare("10.1590/abc", "s/n").isSimilar, SimilarityStatus.undefined)
    // Every occurrence must be a DOI.
    assertEquals(compare("10.1590/abc //@// not a doi", "10.1590/abc").isSimilar, SimilarityStatus.undefined)
    assertEquals(compare("", "10.1590/abc").isSimilar, SimilarityStatus.undefined)

  test("AuthorsComparator recognizes reordered and normalized author lists"):
    val comparator = new AuthorsComparator("authors")
    val left = Document(Seq("authors" -> "Silva, Joao; Souza, Maria"))
    val right = Document(Seq("authors" -> "Joao Silva; Maria Souza"))

    val result = comparator.compare(left, right)

    assertEquals(result.isSimilar, SimilarityStatus.yes)
    assertEquals(result.similarity, 1.0)

  test("AuthorsComparator does not split author lists on commas"):
    val comparator = new AuthorsComparator("authors")
    // One author against three exceeds ceil(1 + 1/2) = 2. Were the commas
    // separators, there would be two authors, and 2 x 3 would be accepted.
    val left = Document(Seq("authors" -> "Silva, Joao, Souza, Maria"))
    val right = Document(Seq("authors" -> "Silva, Joao; Souza, Maria; Silva, Joao Souza"))

    val result = comparator.compare(left, right)

    assertEquals(result.isSimilar, SimilarityStatus.no)
    assertEquals(result.similarity, 0.0)

  test("AuthorsComparator treats \"Anon\" (ignoring case) as empty authors"):
    val comparator = new AuthorsComparator("authors")
    /**
     * Compares two "//@//"-separated author lists.
     * @param left original authors
     * @param right current authors
     * @return similarity status only
     */
    def compare(left: String, right: String) =
      comparator.compare(Document(Seq("authors" -> left)), Document(Seq("authors" -> right))).isSimilar

    // Real case: 23117 x 23129, "Anon" against the real author.
    assertEquals(compare("Anon", "Orozco, Mario"), SimilarityStatus.undefined)
    assertEquals(compare("Orozco, Mario", " ANON "), SimilarityStatus.undefined)
    assertEquals(compare("anon", "Anon"), SimilarityStatus.undefined)
    // Only the whole string: an author named Anon among others is a regular name.
    assertEquals(compare("Anon//@//Silva, Joao", "Orozco, Mario//@//Souza, Maria"), SimilarityStatus.no)
    assertEquals(AuthorsComparator.isEmptyAuthors("Anonymous"), false)
    // "Anón" and "Anónimo", with or without accents, in any case.
    Seq("Anón", "anón", "ANÓN", "Anon", "anon", "ANON", "Anónimo", "anónimo", "ANÓNIMO", "Anonimo", "anonimo",
        "ANONIMO", "AnÓnImO").foreach: value =>
      assert(AuthorsComparator.isEmptyAuthors(value), value)
      assertEquals(compare(value, "Orozco, Mario"), SimilarityStatus.undefined, value)

  test("AuthorsComparator compares institutions (names without comma) by their words"):
    val comparator = new AuthorsComparator("authors")
    /**
     * Compares two "//@//"-separated author lists.
     * @param left original authors
     * @param right current authors
     * @return similarity status only
     */
    def compare(left: String, right: String) =
      comparator.compare(Document(Seq("authors" -> left)), Document(Seq("authors" -> right))).isSimilar

    // One different word: different institutions (Dice of the characters accepted them).
    assertEquals(compare("Sociedad de Biología Celular de Chile", "Sociedad de Genética de Chile"), SimilarityStatus.no)
    assertEquals(compare("Sociedad Chilena de Cardiología", "Sociedad Chilena de Pediatría"), SimilarityStatus.no)
    assertEquals(compare("Ministerio de Salud de Chile", "Ministerio de Salud de Perú"), SimilarityStatus.no)
    // Case, accents, punctuation and function words do not matter; typos are tolerated.
    assertEquals(compare("Instituto nacional de salud", "Instituto Nacional de Salud"), SimilarityStatus.yes)
    assertEquals(compare("Pan American Health Organization", "Pan Américan Health Organization"), SimilarityStatus.yes)
    assertEquals(compare("Brasil. Ministério da Saúde", "Brasil Ministerio de Saude"), SimilarityStatus.yes)
    assertEquals(compare("Organización Panamericana de la Salud", "Organizacion Panamericana de Salud"), SimilarityStatus.yes)
    assertEquals(compare("Organización Panamericana de la Salud", "Organizacón Panamericana de la Salud"), SimilarityStatus.yes)
    // A personal name on one side keeps the personal-name comparison.
    assertEquals(compare("Dagli, Elif", "Dagli Elif"), SimilarityStatus.yes)

    assertEquals(AuthorsComparator.significantWords("sociedad de biologia celular de chile"),
      Seq("sociedad", "biologia", "celular", "chile"))
    assertEqualsDouble(AuthorsComparator.wordSimilarity("", Seq("sociedad", "biologia", "celular", "chile"),
      "", Seq("sociedad", "genetica", "chile")), 4.0 / 7.0, 1e-9)

  test("AuthorsComparator.compatibleSizes accepts t1 <= t2 <= ceil(t1 + t1 / 2)"):
    val maxLonger = Map(1 -> 2, 2 -> 3, 3 -> 5, 4 -> 6, 5 -> 8, 6 -> 9, 7 -> 11, 8 -> 12, 9 -> 14, 10 -> 15)

    maxLonger.foreach: (shorter, longer) =>
      assert(AuthorsComparator.compatibleSizes(shorter, shorter), s"$shorter x $shorter")
      assert(AuthorsComparator.compatibleSizes(shorter, longer), s"$shorter x $longer")
      assert(!AuthorsComparator.compatibleSizes(shorter, longer + 1), s"$shorter x ${longer + 1}")
    assert(!AuthorsComparator.compatibleSizes(4, 3))

  test("AuthorsComparator accepts a longer list with up to 50% more authors"):
    val comparator = new AuthorsComparator("authors")
    val three = "Leão, Lara Stefânia Netto de Oliveira//@//Lima, Ana Beatriz Mori//@//Oliveira, Luciana Silva da Cruz"
    val four = "Beatriz Mori Lima, Ana//@//Cristina Pimenta, Fabiana//@//Silva da Cruz Oliveira, Luciana" +
      "//@//Stefânia Netto de Oliveira Leão, Lara"
    val six = four + "//@//Souza, Pedro//@//Costa, Marcos"

    /**
     * Compares two "//@//"-separated author lists.
     * @param left original authors
     * @param right current authors
     * @return similarity status only
     */
    def compare(left: String, right: String) =
      comparator.compare(Document(Seq("authors" -> left)), Document(Seq("authors" -> right))).isSimilar

    assertEquals(compare(three, four), SimilarityStatus.yes)
    assertEquals(compare(four, three), SimilarityStatus.yes)
    assertEquals(compare(three, six), SimilarityStatus.no)

  test("AuthorsComparator tolerates one unmatched author when the shorter list has four or more"):
    val comparator = new AuthorsComparator("authors")
    /**
     * Compares two "//@//"-separated author lists.
     * @param left original authors
     * @param right current authors
     * @return similarity status only
     */
    def compare(left: String, right: String) =
      comparator.compare(Document(Seq("authors" -> left)), Document(Seq("authors" -> right))).isSimilar

    // Real case: "Romagosa, Elizabeth" was stored as "hzabethzabethzabeth" (Dice 0.435).
    val original = "Dias, Danielle de Carla//@//Ranzani-Paiva, Maria José Tavares//@//Romagosa, Elizabeth" +
      "//@//Santos, Antenor Aguiar//@//Seriani, Robson//@//Tachibana, Leonardo"
    val corrupted = "Aguiar Santos, Antenor//@//de Carla Dias, Danielle//@//hzabethzabethzabeth" +
      "//@//José Tavares Ranzani-Paiva, Maria//@//Seriani, Robson//@//Tachibana, Leonardo"
    assertEquals(compare(original, corrupted), SimilarityStatus.yes)
    assertEquals(compare(corrupted, original), SimilarityStatus.yes)

    val four = "Silva, Joao//@//Souza, Maria//@//Costa, Pedro//@//Lima, Ana"
    assertEquals(compare(four, "Silva, Joao//@//Souza, Maria//@//Costa, Pedro//@//Barbosa, Ricardo"), SimilarityStatus.yes)
    // Two unmatched authors are too many.
    assertEquals(compare(four, "Silva, Joao//@//Souza, Maria//@//Ferreira, Tiago//@//Barbosa, Ricardo"), SimilarityStatus.no)
    // Three authors must all match.
    assertEquals(compare("Silva, Joao//@//Souza, Maria//@//Costa, Pedro",
      "Silva, Joao//@//Souza, Maria//@//Barbosa, Ricardo"), SimilarityStatus.no)

    assertEquals(AuthorsComparator.maxUnmatchedAuthors(3), 0)
    assertEquals(AuthorsComparator.maxUnmatchedAuthors(4), 1)
    assertEquals(AuthorsComparator.maxUnmatchedAuthors(10), 1)

  test("NGramComparator reports Dice result after ngram passes threshold"):
    val comparator = new NGramComparator("title", normalize = false, minSimilarity = 0.55)
    val left = Document(Seq("title" -> "aaaaaa"))
    val right = Document(Seq("title" -> "aaaabb"))

    val result = comparator.compare(left, right)

    assertEquals(result.name, "NGramComparator")
    assertEquals(result.similarity, 0.6)
    assertEquals(result.isSimilar, SimilarityStatus.yes)

  test("UrlsComparator compares decoded URLs and reports raw and decoded values"):
    val comparator = new UrlsComparator("link", followRedirects = false)
    val encodedUrl = "http%3A%2F%2Fexample.org%2Farticle%3Fid%3D123"
    val decodedUrl = "http://example.org/article?id=123"

    val result = comparator.compare(
      Document(Seq("link" -> encodedUrl)),
      Document(Seq("link" -> decodedUrl))
    )

    assertEquals(result.isSimilar, SimilarityStatus.yes)
    assertEquals(result.similarity, 1.0)
    assertEquals(result.originalField, encodedUrl)
    assertEquals(result.currentField, decodedUrl)
    assertEquals(result.originalFieldOther, Some(decodedUrl))
    assertEquals(result.currentFieldOther, Some(decodedUrl))

  test("UrlsComparator reads pid from HTML-escaped URLs"):
    val comparator = new UrlsComparator("link", followRedirects = false)
    val scielo = "http://old.scielo.br/scielo.php?script=sci_arttext&amp;pid=S1519-698420040%s00001&amp;lng=en&amp;nrm=iso&amp;tlng=en"

    /**
     * Compares two raw "link" values with the URLs comparator.
     * @param original URL of the original document
     * @param current URL of the current document
     * @return similarity status only
     */
    def compare(original: String, current: String) =
      comparator.compare(Document(Seq("link" -> original)), Document(Seq("link" -> current))).isSimilar

    assertEquals(compare(scielo.format("03"), scielo.format("04")), SimilarityStatus.no)
    assertEquals(compare(scielo.format("03"), scielo.format("03")), SimilarityStatus.yes)
    assertEquals(compare(scielo.format("03"), scielo.format("03").replace("&amp;", "&")), SimilarityStatus.yes)
    assertEquals(compare(scielo.format("03"), scielo.format("03").replace("&amp;", "&amp;amp;")), SimilarityStatus.yes)

  test("UrlsComparator tolerates quotes and illegal characters"):
    val comparator = new UrlsComparator("link", followRedirects = false)
    val url = "http://old.scielo.br/scielo.php?script=sci_arttext&pid=S1519-69842004000%s00001&lng=en&tlng=en"

    /**
     * Compares two raw "link" values with the URLs comparator.
     * @param original URL of the original document
     * @param current URL of the current document
     * @return similarity status only
     */
    def compare(original: String, current: String) =
      comparator.compare(Document(Seq("link" -> original)), Document(Seq("link" -> current))).isSimilar

    assertEquals(compare(url.format("3") + "%22", url.format("4") + "%22"), SimilarityStatus.no)
    assertEquals(compare(url.format("3") + "%22", url.format("3")), SimilarityStatus.yes)
    assertEquals(compare("\"" + url.format("3") + "\"", url.format("3")), SimilarityStatus.yes)
    assertEquals(compare(url.format("3") + "&title=a b", url.format("3")), SimilarityStatus.yes)

  test("UrlsComparator.cleanUrl unescapes entities and encodes illegal characters"):
    assertEquals(UrlsComparator.cleanUrl("http://h/p?a=1&amp;b=2"), "http://h/p?a=1&b=2")
    assertEquals(UrlsComparator.cleanUrl(" \"http://h/p?a=1\" "), "http://h/p?a=1")
    assertEquals(UrlsComparator.cleanUrl("http://h/p?a=1%22"), "http://h/p?a=1")
    assertEquals(UrlsComparator.cleanUrl("http://h/p?q=a b"), "http://h/p?q=a%20b")
    assertEquals(UrlsComparator.cleanUrl("http://h/p?q=100%"), "http://h/p?q=100%")

  test("UrlsComparator.sameUrl: host ignoring case, default ports, id/pid or path"):
    /**
     * Applies UrlsComparator.sameUrl to two parsed URLs, without network access.
     * @param original first URL
     * @param current second URL
     * @return whether they denote the same resource
     */
    def same(original: String, current: String): Boolean =
      UrlsComparator.sameUrl(UrlsComparator.toUrlElement(original).get, UrlsComparator.toUrlElement(current).get)

    assert(same("http://Example.ORG/a", "http://example.org/a"))
    // http and https, explicit or implicit default ports.
    assert(same("http://example.org/a", "https://example.org/a"))
    assert(same("https://example.org:443/a", "http://example.org/a"))
    assert(!same("http://example.org:8080/a", "http://example.org/a"))
    assert(!same("http://example.org/a", "http://example.com/a"))
    // Without id/pid the path decides; other parameters are ignored.
    assert(same("http://example.org/a?lang=pt", "http://example.org/a?lang=en#top"))
    assert(!same("http://example.org/a", "http://example.org/b"))
    // With id/pid the parameter decides, even on the same path.
    assert(same("http://example.org/a.php?pid=1", "http://example.org/b.php?pid=1"))
    assert(!same("http://example.org/scielo.php?pid=1", "http://example.org/scielo.php?pid=2"))
    assert(!same("http://example.org/scielo.php?pid=1", "http://example.org/scielo.php"))

  test("UrlsComparator splits occurrences with a literal separator and reads repeated fields"):
    val comparator = new UrlsComparator("link", occSeparator = "|", followRedirects = false)
    /**
     * Compares whole documents, so repeated fields can be tested.
     * @param original original document
     * @param current current document
     * @return comparison result
     */
    def compare(original: Document, current: Document) = comparator.compare(original, current)

    val split = compare(Document(Seq("link" -> "http://example.org/x|http://example.org/a")),
      Document(Seq("link" -> "http://example.org/a")))
    assertEquals(split.isSimilar, SimilarityStatus.yes)
    assertEquals(split.originalField, "http://example.org/a")

    val repeated = compare(Document(Seq("link" -> "http://example.org/x", "link" -> "http://example.org/a")),
      Document(Seq("link" -> "http://example.org/a")))
    assertEquals(repeated.isSimilar, SimilarityStatus.yes)

    val different = compare(Document(Seq("link" -> "http://example.org/x|http://example.org/y")),
      Document(Seq("link" -> "http://example.org/a")))
    assertEquals(different.isSimilar, SimilarityStatus.no)
    assertEquals(different.originalField, "http://example.org/x|http://example.org/y")
    // Values without a valid URL are undefined.
    assertEquals(compare(Document(Seq("link" -> "not a url")), Document(Seq("link" -> "http://example.org/a"))).isSimilar,
      SimilarityStatus.undefined)

  test("NumberComparator extracts the first numeric match"):
    val comparator = new NumberComparator("volume", regex = "\\d+")
    val result = comparator.compare(
      Document(Seq("volume" -> "vol. 012, issue 3")),
      Document(Seq("volume" -> "Volume 12"))
    )

    assertEquals(result.originalFieldOther, Some("12"))
    assertEquals(result.currentFieldOther, Some("12"))
    assertEquals(result.isSimilar, SimilarityStatus.yes)
    assertEquals(result.similarity, 1.0)

  test("NumberComparator falls back to Roman numeral conversion when no number matches"):
    val comparator = new NumberComparator("volume")
    val result = comparator.compare(
      Document(Seq("volume" -> "IX")),
      Document(Seq("volume" -> "Volume 9"))
    )

    assertEquals(result.originalFieldOther, Some("9"))
    assertEquals(result.currentFieldOther, Some("9"))
    assertEquals(result.isSimilar, SimilarityStatus.yes)

  test("NumberComparator returns no for different numbers and undefined for unparseable values"):
    val comparator = new NumberComparator("volume")
    val different = comparator.compare(
      Document(Seq("volume" -> "IX")),
      Document(Seq("volume" -> "10"))
    )
    val unparseable = comparator.compare(
      Document(Seq("volume" -> "unknown")),
      Document(Seq("volume" -> "10"))
    )

    assertEquals(different.isSimilar, SimilarityStatus.no)
    assertEquals(different.similarity, 0.0)
    assertEquals(unparseable.isSimilar, SimilarityStatus.undefined)
    assertEquals(unparseable.similarity, 0.0)

  test("comparators mark two empty fields as undefined with zero similarity"):
    val left = Document(Seq("missing" -> "", "authors" -> "", "link" -> ""))
    val right = Document(Seq("missing" -> "", "authors" -> "", "link" -> ""))
    val comparators = Seq(
      new ExactComparator("missing", normalize = false),
      new ExactComparator("missing", normalize = true),
      new DiceComparator("missing", normalize = false, minSimilarity = 0.0),
      new DiceComparator("missing", normalize = true, minSimilarity = 0.0),
      new NGramComparator("missing", normalize = false, minSimilarity = 0.0),
      new NGramComparator("missing", normalize = true, minSimilarity = 0.0),
      new RegexComparator("missing", normalize = false, regex = "\\d+", compString = "$0"),
      new RegexComparator("missing", normalize = true, regex = "\\d+", compString = "$0"),
      new LevenshteinComparator("missing", normalize = false, minSimilarity = 0.0),
      new JaccardComparator("missing", normalize = false, minSimilarity = 0.0),
      new LevenshteinJaccardComparator("missing", normalize = false, minSimilarity = 0.0),
      new AuthorsComparator("authors"),
      new UrlsComparator("link", followRedirects = false),
      new DoiComparator("missing")
    )

    val results = comparators.map(_.compare(left, right))

    assert(results.forall(_.isSimilar == SimilarityStatus.undefined))
    assertEquals(results.map(_.similarity), Seq.fill(comparators.size)(0.0))

  test("comparators mark one empty field as undefined with zero similarity"):
    val left = Document(Seq("title" -> "present", "authors" -> "Silva, Joao"))
    val right = Document(Seq.empty)
    val comparators = Seq(
      new ExactComparator("title", normalize = false),
      new DiceComparator("title", normalize = false, minSimilarity = 0.0),
      new NGramComparator("title", normalize = false, minSimilarity = 0.0),
      new RegexComparator("title", normalize = false, regex = "\\d+", compString = "$0"),
      new AuthorsComparator("authors")
    )

    val results = comparators.map(_.compare(left, right))

    assert(results.forall(_.isSimilar == SimilarityStatus.undefined))
    assertEquals(results.map(_.similarity), Seq.fill(comparators.size)(0.0))

  /**
   * Compares two "initial_page" values with a normalizing RegexComparator.
   * @param original page of the original document
   * @param current page of the current document
   * @param regex pattern applied to each occurrence (default: first page
   *        number, without an "e" prefix and leading zeros)
   * @param compString replacement that builds the compared value
   * @return comparison result
   */
  private def pages(original: String, current: String, regex: String = "e?0*(\\d+)", compString: String = "$1"): dd.interfaces.CompResult =
    new RegexComparator("initial_page", normalize = true, regex = regex, compString = compString)
      .compare(Document(Seq("initial_page" -> original)), Document(Seq("initial_page" -> current)))

  test("RegexComparator applies the regex to each occurrence before normalizing"):
    // Ranges and several occurrences are no longer joined into one number.
    assertEquals(pages("12-15", "12").isSimilar, SimilarityStatus.yes)
    assertEquals(pages("12//@//15", "12").isSimilar, SimilarityStatus.yes)
    assertEquals(pages("12//@//15", "15").isSimilar, SimilarityStatus.yes)
    assertEquals(pages("p. 12", "12").isSimilar, SimilarityStatus.yes)
    assertEquals(pages("E12", "12").isSimilar, SimilarityStatus.yes)
    assertEquals(pages("012", "12").isSimilar, SimilarityStatus.yes)
    assertEquals(pages("12-15", "13-15").isSimilar, SimilarityStatus.no)
    assertEquals(pages("12-15", "12").currentFieldOther, Some("12"))

  test("RegexComparator is undefined when no occurrence matches the regex"):
    assertEquals(pages("s.p.", "s.p.").isSimilar, SimilarityStatus.undefined)
    assertEquals(pages("s.p.", "12").isSimilar, SimilarityStatus.undefined)

  test("RegexComparator keeps separators for the regex and supports $0"):
    val date = "(\\d\\d\\d\\d-\\d\\d-\\d\\d)"
    assertEquals(pages("início 2020-01-31", "2020-01-31", date).isSimilar, SimilarityStatus.yes)
    assertEquals(pages("2020-01-31", "2020-02-01", date).isSimilar, SimilarityStatus.no)
    assertEquals(pages("ano 2020", "2020", "\\d{4}", "$0").isSimilar, SimilarityStatus.yes)
