package dd.reporters

import dd.interfaces.CompResult

/** Text written by the reporters for a {@link SimilarityStatus}. */
private[reporters] object ReporterSimilarityStatus:
  /**
   * Formats the similarity status for reporter output.
   *
   * @param result comparison result
   * @return "yes", "no" or "undefined"
   */
  def displayValue(result: CompResult): String =
    result.isSimilar.toString
