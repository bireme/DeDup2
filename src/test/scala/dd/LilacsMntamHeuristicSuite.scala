package dd

import dd.heuristics.LilacsMntamHeuristic
import dd.interfaces.SimilarityStatus.{no, yes}
import dd.interfaces.{CompResult, Document, SimilarityStatus}

/**
 * Tests that LilacsMntamHeuristic decides on pages from the comparator
 * status rather than from the raw page text.
 */
class LilacsMntamHeuristicSuite extends munit.FunSuite:
  /**
   * Builds a comparison result of a fictitious comparator.
   * @param field compared field
   * @param original original value
   * @param current current value
   * @param similarity similarity score
   * @param status similarity status
   * @return result without normalized values
   */
  private def result(field: String, original: String, current: String,
                     similarity: Double, status: SimilarityStatus): CompResult =
    CompResult("test", field, original, current, None, None, similarity, status)

  /**
   * Builds results where title, author and year match, the monographic title
   * differs, and the pages have the given values and status.
   * @param pageOriginal original page text
   * @param pageCurrent current page text
   * @param pageStatus status of the page comparison (similarity 1.0 for yes, 0.0 otherwise)
   * @return results in comparator order
   */
  private def results(pageOriginal: String, pageCurrent: String, pageStatus: SimilarityStatus): Seq[CompResult] =
    Seq(
      result("title", "t", "t", 1.0, yes),
      result("title_monographic", "m", "m", 0.5, no),
      result("author", "Silva, J", "Silva, J", 1.0, yes),
      result("publication_year", "2020", "2020", 1.0, yes),
      result("initial_page", pageOriginal, pageCurrent, if pageStatus == yes then 1.0 else 0.0, pageStatus)
    )

  test("the pages are compared through the comparator result, not the raw text"):
    val heuristic = LilacsMntamHeuristic()
    // "012" and "12" are the same page for the regex comparator.
    assert(heuristic.isDuplicated(Document(Seq.empty), results("012", "12", yes)))
    assert(!heuristic.isDuplicated(Document(Seq.empty), results("12", "12", no)))
