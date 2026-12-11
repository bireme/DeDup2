package dd.tools

/**
 * Similarity of two strings based on the overlap of their character n-grams.
 */
object NGram:
  /**
   * Computes the n-gram similarity of two strings: common n-grams (counted
   * with repetition) divided by the n-gram count of the longer string.
   *
   * @param left first string
   * @param right second string
   * @param n n-gram size, positive (default 2, character bigrams)
   * @return 1.0 for equal strings, 0.0 when either string is shorter than
   *         {@code n}, otherwise a value between 0.0 and 1.0
   * @throws IllegalArgumentException when {@code n} is not positive
   */
  def score(left: String, right: String, n: Int = 2): Double =
    require(n > 0, "Ngram score, n-gram size must be a positive number.")
    nGram(left.toList, right.toList, n)

  /**
   * Computes the n-gram similarity of two token lists (see {@link score}).
   *
   * @param left first token list
   * @param right second token list
   * @param n n-gram size
   * @return multiset intersection of the n-grams over the larger n-gram count
   */
  private def nGram[T](left: List[T], right: List[T], n: Int): Double =
    if left.length < n || right.length < n then
      0d
    else if left == right then
      1d
    else
      val leftTokens: List[List[T]] = tokenize(left, n)
      val rightTokens: List[List[T]] = tokenize(right, n)
      val distance: Int = leftTokens.intersect(rightTokens).length
      distance.toDouble / math.max(leftTokens.length, rightTokens.length)

  @annotation.tailrec
  /**
   * Splits the input into overlapping n-grams. The last n-gram is the final
   * {@code n} tokens, or the whole input when it is not longer than {@code n}.
   *
   * @param input tokens to split
   * @param n n-gram size
   * @param acc n-grams built so far (tail recursion accumulator)
   * @return n-grams in input order
   */
  private def tokenize[T](input: List[T], n: Int, acc: List[List[T]] = Nil): List[List[T]] =
    if input.length <= n then acc :+ input
    else tokenize(input.tail, n, acc :+ input.take(n))
