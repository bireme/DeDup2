package dd

import dd.heuristics.{LilacsSasHeuristic, LilacsSasHeuristicThree}
import dd.interfaces.SimilarityStatus.{no, undefined, yes}
import dd.interfaces.{CompResult, Document, SimilarityStatus}

/**
 * Tests the decision rules of LilacsSasHeuristic (DOI, URL, retraction
 * notices, identical or similar titles, empty and different bibliographic
 * fields) and of LilacsSasHeuristicThree (title, journal and year).
 */
class LilacsSasHeuristicSuite extends munit.FunSuite:
  private val candidate: Document = Document(Seq("id" -> "2"))

  /**
   * Creates the results required by the SAS heuristics.
   *
   * @param urlStatus status of the URL comparison
   * @param overrides statuses replacing the default {@code yes} of other fields
   * @param titleSimilarity similarity score of the title comparison
   * @param doiStatus status of the DOI comparison
   */
  private def results(urlStatus: SimilarityStatus,
                      overrides: Map[String, SimilarityStatus] = Map.empty,
                      titleSimilarity: Double = 1.0,
                      doiStatus: SimilarityStatus = undefined): Seq[CompResult] =
    val title = result("title", overrides.getOrElse("title", yes)).copy(similarity = titleSimilarity)
    title +: Seq("title_serial", "volume_serial", "issue_number", "author", "initial_page")
      .map(field => result(field, overrides.getOrElse(field, yes))) :+
      result("electronic_address", urlStatus) :+
      result("doi_number", doiStatus)

  /**
   * Creates one comparator result for the requested field and status. The
   * heuristic only reads the statuses and the title similarity; it never
   * accesses the network (the URL comparator does).
   */
  private def result(fieldName: String, status: SimilarityStatus): CompResult =
    CompResult("TestComparator", fieldName, "value", "value", None, None,
      if status == yes then 1.0 else 0.0, status)

  /**
   * Runs the default SAS heuristic on a fixed candidate.
   * @param results comparison results
   * @return the heuristic decision
   */
  private def isDuplicated(results: Seq[CompResult]): Boolean =
    new LilacsSasHeuristic().isDuplicated(candidate, results)

  test("default SAS heuristic accepts matching bibliographic fields and URLs"):
    assert(isDuplicated(results(yes)))

  /** Bibliographic fields other than the title. */
  private val bibliographic: Seq[String] = Seq("title_serial", "volume_serial", "issue_number", "author", "initial_page")

  /** Similarity of the titles of records 41320 and 41321 ("I. Parte" and "II parte"). */
  private val partTitleSimilarity: Double = 80.0 / 81.0

  test("NoticeTag finds retraction and erratum tags in four languages, ignoring case and accents"):
    import dd.tools.NoticeTag.hasTag
    val tagged = Seq(
      "[RETRACTED ARTICLE] Characteristics of liver fibrosis",
      "[retracted article]: evaluation of enemas containing sucralfate",
      "Retraction: Effects of X",
      "Sampling plan for the analysis of aflatoxin [Erratum]",
      "(Corrigendum) Title",
      "[Artículo retractado]",
      "[ARTÍCULO RETRACTADO] Título",
      "[Fe de erratas] Título",
      "Título (Corrección)",
      "[ARTIGO RETRATADO] Vaccinia bovina em gado leiteiro",
      "[Artigo Parcialmente Retratado] Título",
      "[Artigo retirado] Título",
      "[Errata] Tecnologias relacionais",
      "[articulo retrattado] Título",
      "[Article rétracté] Titre",
      "Rétractation : Titre",
      "[Rectificatif] Titre")
    tagged.foreach(title => assert(hasTag(title), title))

    val untagged = Seq(
      "Characteristics of liver fibrosis with different etiologies",
      "Correction of scoliosis in adolescents",
      "Correction of scoliosis: a review",
      "Erratic behaviour of patients: a study",
      "[Editorial] Zika en el Perú",
      "Sentando las bases para la indización [Editorial]",
      "(In)visibility of children with special health needs",
      "[article portrayed]",
      "")
    untagged.foreach(title => assert(!hasTag(title), title))

  test("default SAS heuristic: an article and its retraction notice with the same DOI are not duplicated"):
    /**
     * Builds results with a similar DOI, different URL and pages, the given
     * issue status and the given title texts.
     * @param original original title
     * @param current current title
     * @param issue status of the issue number comparison
     * @return results to give to the heuristic
     */
    def withTitles(original: String, current: String, issue: SimilarityStatus): Seq[CompResult] =
      results(no, Map("issue_number" -> issue, "initial_page" -> no), doiStatus = yes).map:
        res => if res.fieldName == "title" then res.copy(originalField = original, currentField = current) else res

    // Real case 898127 x 1387749: the notice was published in issue 4, the article in issue 3.
    val article = "Percepção dos Professores de Medicina de uma Escola Pública Brasileira"
    val notice = "[ARTIGO RETRATADO] Percepção dos Professores de Medicina de uma Escola Pública Brasileira"
    assert(!isDuplicated(withTitles(article, notice, no)))
    assert(!isDuplicated(withTitles(notice, article, no)))
    // Same issue: the record of the retracted article itself, still duplicated.
    assert(isDuplicated(withTitles(article, notice, yes)))
    // Both or neither titles tagged: the DOI decides.
    assert(isDuplicated(withTitles(notice, notice, no)))
    assert(isDuplicated(withTitles(article, article, no)))

  test("default SAS heuristic: a similar DOI is enough with identical titles, similar authors or similar pages"):
    val notIdentical: Double = 0.9
    val emptyBibliographic: Map[String, SimilarityStatus] = bibliographic.map(_ -> undefined).toMap

    // Identical titles: enough, even with every other field empty or different.
    assert(isDuplicated(results(undefined, emptyBibliographic, doiStatus = yes)))
    assert(isDuplicated(results(no, Map("author" -> no, "initial_page" -> no), doiStatus = yes)))
    // Titles not identical: similar authors or similar pages are enough.
    assert(isDuplicated(results(no, Map("initial_page" -> no), titleSimilarity = notIdentical, doiStatus = yes)))
    assert(isDuplicated(results(no, Map("author" -> no), titleSimilarity = notIdentical, doiStatus = yes)))
    // Titles not identical and neither similar authors nor similar pages:
    // the DOI alone is not enough.
    assert(!isDuplicated(results(undefined, emptyBibliographic, titleSimilarity = notIdentical, doiStatus = yes)))
    assert(!isDuplicated(results(no, Map("author" -> no, "initial_page" -> no), titleSimilarity = notIdentical,
      doiStatus = yes)))
    assert(!isDuplicated(results(undefined, Map("author" -> undefined, "initial_page" -> no),
      titleSimilarity = notIdentical, doiStatus = yes)))

  test("default SAS heuristic: a different DOI rejects the pair, whatever the other results"):
    assert(!isDuplicated(results(yes, doiStatus = no)))
    assert(!isDuplicated(results(undefined, doiStatus = no)))
    assert(!isDuplicated(results(no, doiStatus = no)))

  test("default SAS heuristic: similar URLs and similar authors are enough when no result is different"):
    // Similar but not identical titles, empty pages and issue: the general
    // rule would reject the pair, the similar URL and authors accept it.
    val emptyPagesAndIssue = Map("initial_page" -> undefined, "issue_number" -> undefined)
    assert(isDuplicated(results(yes, emptyPagesAndIssue, titleSimilarity = 0.9)))
    assert(!isDuplicated(results(undefined, emptyPagesAndIssue, titleSimilarity = 0.9)))
    // One different result: the URL and the authors no longer decide.
    assert(!isDuplicated(results(yes, emptyPagesAndIssue + ("issue_number" -> no), titleSimilarity = 0.9)))
    assert(!isDuplicated(results(yes, Map("title_serial" -> no, "initial_page" -> no))))
    // Different authors: the URL does not help and the other results decide.
    assert(!isDuplicated(results(yes, Map("title" -> no, "title_serial" -> no, "author" -> no))))
    assert(isDuplicated(results(yes, Map("author" -> no))))
    assert(!isDuplicated(results(yes, Map("author" -> no), titleSimilarity = 0.9)))
    assert(isDuplicated(results(yes, Map("author" -> undefined), titleSimilarity = 0.9)))

  test("default SAS heuristic: similar URLs and similar pages are enough when no result is different"):
    // Similar but not identical titles, empty authors and issue: two empty
    // fields, so the general rule would reject the pair; the similar URL and
    // pages accept it.
    val emptyAuthorsAndIssue = Map("author" -> undefined, "issue_number" -> undefined)
    assert(isDuplicated(results(yes, emptyAuthorsAndIssue, titleSimilarity = 0.9)))
    // Without the similar URL, the general rule decides.
    assert(!isDuplicated(results(undefined, emptyAuthorsAndIssue, titleSimilarity = 0.9)))
    // Neither similar authors nor similar pages: the URL alone is not enough.
    assert(!isDuplicated(results(yes, emptyAuthorsAndIssue + ("initial_page" -> undefined), titleSimilarity = 0.9)))
    // Similar pages but different authors: one different result, the URL no longer decides.
    assert(!isDuplicated(results(yes, Map("author" -> no, "issue_number" -> undefined), titleSimilarity = 0.9)))

  test("default SAS heuristic does not require similar journal titles"):
    assert(isDuplicated(results(undefined, Map("title_serial" -> no))))
    assert(isDuplicated(results(undefined, Map("title_serial" -> undefined))))

  test("default SAS heuristic without a similar DOI or URL allows at most one different result"):
    assert(isDuplicated(results(undefined, Map("issue_number" -> no))))
    assert(!isDuplicated(results(undefined, Map("issue_number" -> no, "author" -> no))))
    assert(!isDuplicated(results(no, Map("initial_page" -> no))))

  test("default SAS heuristic counts a different URL as one difference"):
    // Identical titles, every other field filled and similar pages: the URL is
    // the only difference allowed.
    assert(isDuplicated(results(no)))
    assert(!isDuplicated(results(no, Map("issue_number" -> no))))
    assert(!isDuplicated(results(no, Map("initial_page" -> undefined))))
    assert(!isDuplicated(results(no, bibliographic.map(_ -> undefined).toMap)))
    // Similar titles allow no difference.
    assert(!isDuplicated(results(no, titleSimilarity = 0.9)))

  test("identical titles without DOI and URL: no difference accepts empty bibliographic fields"):
    assert(isDuplicated(results(undefined)))
    assert(isDuplicated(results(undefined, Map("initial_page" -> undefined))))
    // Only the title is filled: there is no minimum number of similar results.
    assert(isDuplicated(results(undefined, bibliographic.map(_ -> undefined).toMap)))

  test("identical titles without DOI and URL: one difference requires every bibliographic field and similar pages"):
    assert(isDuplicated(results(undefined, Map("issue_number" -> no))))
    // The only difference is in the pages.
    assert(!isDuplicated(results(undefined, Map("initial_page" -> no))))
    // Records 7592 and 7595: issue different and pages empty.
    assert(!isDuplicated(results(undefined, Map("issue_number" -> no, "initial_page" -> undefined))))
    assert(!isDuplicated(results(undefined, Map("issue_number" -> no, "author" -> undefined))))

  test("similar titles without DOI and URL: no difference, at most one empty field and similar pages"):
    assert(isDuplicated(results(undefined, titleSimilarity = 0.9)))
    assert(isDuplicated(results(undefined, Map("author" -> undefined), titleSimilarity = 0.9)))
    assert(isDuplicated(results(undefined, Map("title_serial" -> undefined), titleSimilarity = 0.9)))
    assert(!isDuplicated(results(undefined, Map("author" -> undefined, "volume_serial" -> undefined),
      titleSimilarity = 0.9)))
    assert(!isDuplicated(results(undefined, Map("issue_number" -> no), titleSimilarity = 0.9)))
    assert(!isDuplicated(results(undefined, Map("initial_page" -> no), titleSimilarity = 0.9)))

  test("similar titles without DOI and URL: empty pages are rejected (records 41320 and 41321)"):
    assert(!isDuplicated(results(undefined, Map("initial_page" -> undefined), titleSimilarity = partTitleSimilarity)))
    assert(isDuplicated(results(undefined, titleSimilarity = partTitleSimilarity)))

  /** Removes the URL and DOI results, as in a configuration without those comparators. */
  private def withoutUrlAndDoi(results: Seq[CompResult]): Seq[CompResult] =
    results.filterNot(result => result.fieldName == "electronic_address" || result.fieldName == "doi_number")

  test("without URL and DOI comparators, empty fields are counted the same way"):
    // Identical titles, one difference, two empty fields: was accepted when the
    // count included the missing URL and DOI comparators.
    assert(!isDuplicated(withoutUrlAndDoi(results(undefined,
      Map("issue_number" -> no, "author" -> undefined, "initial_page" -> undefined)))))
    assert(isDuplicated(withoutUrlAndDoi(results(undefined, Map("issue_number" -> no)))))
    // Similar titles: at most one empty field and similar pages.
    assert(isDuplicated(withoutUrlAndDoi(results(undefined, Map("author" -> undefined), titleSimilarity = 0.9))))
    assert(!isDuplicated(withoutUrlAndDoi(results(undefined,
      Map("author" -> undefined, "volume_serial" -> undefined), titleSimilarity = 0.9))))
    assert(!isDuplicated(withoutUrlAndDoi(results(undefined, Map("initial_page" -> undefined),
      titleSimilarity = partTitleSimilarity))))

  test("with or without URL and DOI comparators, undefined URL and DOI give the same decision"):
    val cases: Seq[(Map[String, SimilarityStatus], Double)] = Seq(
      (Map.empty, 1.0),
      (Map("issue_number" -> no), 1.0),
      (Map("issue_number" -> no, "initial_page" -> undefined), 1.0),
      (bibliographic.map(_ -> undefined).toMap, 1.0),
      (Map("initial_page" -> no, "author" -> no), 1.0),
      (Map.empty, 0.9),
      (Map("author" -> undefined), 0.9),
      (Map("author" -> undefined, "volume_serial" -> undefined), 0.9),
      (Map("initial_page" -> undefined), partTitleSimilarity),
      (Map("issue_number" -> no), 0.9))

    cases.foreach: (overrides, titleSimilarity) =>
      val withComparators: Seq[CompResult] = results(undefined, overrides, titleSimilarity)
      assertEquals(isDuplicated(withoutUrlAndDoi(withComparators)), isDuplicated(withComparators),
        s"$overrides, title similarity $titleSimilarity")

  /**
   * Results of the LILACS_Sas_Three schema: title, journal title and
   * publication year.
   */
  private def threeResults(journal: SimilarityStatus,
                           year: SimilarityStatus,
                           titleSimilarity: Double = 1.0): Seq[CompResult] =
    Seq(result("title", yes).copy(similarity = titleSimilarity),
        result("title_serial", journal),
        result("publication_year", year))

  /**
   * Runs the three-field SAS heuristic on a fixed candidate.
   * @param results comparison results
   * @return the heuristic decision
   */
  private def isThreeDuplicated(results: Seq[CompResult]): Boolean =
    new LilacsSasHeuristicThree().isDuplicated(candidate, results)

  test("three-field SAS heuristic: identical titles reject a different journal or year"):
    assert(isThreeDuplicated(threeResults(yes, yes)))
    assert(isThreeDuplicated(threeResults(undefined, undefined)))
    assert(isThreeDuplicated(threeResults(undefined, yes)))
    assert(isThreeDuplicated(threeResults(yes, undefined)))
    assert(!isThreeDuplicated(threeResults(no, yes)))
    assert(!isThreeDuplicated(threeResults(yes, no)))
    assert(!isThreeDuplicated(threeResults(no, undefined)))

  test("three-field SAS heuristic: similar titles require a similar journal and year"):
    assert(isThreeDuplicated(threeResults(yes, yes, 0.9)))
    assert(!isThreeDuplicated(threeResults(undefined, yes, 0.9)))
    assert(!isThreeDuplicated(threeResults(yes, undefined, 0.9)))
    assert(!isThreeDuplicated(threeResults(no, yes, 0.9)))
    assert(!isThreeDuplicated(threeResults(yes, no, 0.9)))

  test("three-field SAS heuristic ignores the other comparators"):
    val extra = Seq(result("initial_page", no), result("author", no), result("doi_number", no))
    assert(isThreeDuplicated(threeResults(yes, yes, 0.9) ++ extra))
