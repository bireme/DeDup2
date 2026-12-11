package dd.tools

import java.io.File
import java.nio.file.Path
import java.text.Normalizer
import java.text.Normalizer.Form
import java.util.Locale
import java.util.regex.Pattern

import scala.jdk.CollectionConverters.IteratorHasAsScala
import scala.util.{Failure, Success, Try}

import dd.interfaces.{DocsProducer, Document}
import org.apache.lucene.analysis.Analyzer
import org.apache.lucene.document
import org.apache.lucene.document.{Field, StoredField, TextField}
import org.apache.lucene.index.{IndexWriter, IndexWriterConfig}
import org.apache.lucene.store.{Directory, FSDirectory}
import play.api.libs.json.{JsArray, JsObject, JsString, JsValue, Json}

/**
 * Shared utility functions used across indexing, conversion, and serialization.
 *
 * This module centralizes reusable helpers for text normalization, Lucene
 * document conversion, index creation, and JSON serialization so the rest of
 * the codebase can stay focused on domain-specific processing.
 */
object Tools:
  /** Default field separator of the CSV files read and written by the tools. */
  val DefaultCsvFieldSeparator: Char = '|'

  /**
   * Returns the value to show when logging a command-line parameter: secrets
   * (names containing "password", or "pswd") are replaced by "***".
   *
   * @param name parameter name
   * @param value parameter value
   * @return the value itself, or "***" for secrets
   */
  def loggableParameter(name: String, value: String): String =
    val lower: String = name.toLowerCase(java.util.Locale.ROOT)
    if lower.contains("password") || lower == "pswd" then "***" else value

  /** Credentials profile used when -credentials is not informed. */
  val DefaultCredentialsProfile: String = "fiadmin"

  /**
   * Resolves the MySQL user and password of a command-line tool.
   *
   * -mySqlUser and -mySqlPassword, when informed, take precedence. Otherwise the
   * values come from the credentials file (conf/credenciais.txt, or the path in
   * the dedup.credentials property / DEDUP_CREDENTIALS variable), profile given
   * by -credentials (default "fiadmin"). This keeps the password out of the
   * command line and of the logs.
   *
   * @param parameters parsed command-line parameters
   * @return MySQL user and password
   */
  def mySqlCredentials(parameters: Map[String, String]): Try[(String, String)] =
    (parameters.get("mySqlUser"), parameters.get("mySqlPassword")) match
      case (Some(user), Some(password)) => Success((user, password))
      case (user, password) =>
        val profile: String = parameters.get("credentials").filter(_.nonEmpty).getOrElse(DefaultCredentialsProfile)
        dd.configurators.ConfMain.readCredentials(dd.configurators.ConfMain.credentialsFile, profile).map:
          (fileUser, filePassword) => (user.getOrElse(fileUser), password.getOrElse(filePassword))

  /**
   * Parses command-line options of the form {@code -name=value} (spaces around
   * "=" allowed) and {@code --flag}; a flag is stored with an empty value. An
   * argument surrounded by matching single or double quotes is unquoted first.
   * A later occurrence of the same option overrides an earlier one.
   *
   * @param args command-line arguments
   * @return option names (without the leading dashes) mapped to their values,
   *         or a failure when an argument cannot be parsed
   */
  def parseCommandLineArgs(args: Array[String]): Try[Map[String, String]] =
    Try:
      args.foldLeft(Map.empty[String, String]):
        case (map, rawArgument) =>
          val argument: String =
            if rawArgument.length >= 2 &&
              ((rawArgument.head == '\'' && rawArgument.last == '\'') ||
                (rawArgument.head == '"' && rawArgument.last == '"'))
            then rawArgument.substring(1, rawArgument.length - 1)
            else rawArgument

          val split: Array[String] = argument.split(" *= *", 2)
          if split.length == 1 then map + (split(0).substring(2) -> "")
          else map + (split(0).substring(1) -> split(1))

  // Patterns compiled once: the normalizers run for every compared document pair.
  private val NonAlphanumeric: Pattern = Pattern.compile("[^\\p{L}\\p{N}]")
  private val Marks: Pattern = Pattern.compile("\\p{M}")
  private val NonAlphanumericOrSpace: Pattern = Pattern.compile("[^\\p{L}\\p{N}\\s]")
  private val Spaces: Pattern = Pattern.compile("\\s+")
  private val RomanNumeral: Pattern = Pattern.compile(
    "^(M{0,3})(CM|CD|D?C{0,3})(XC|XL|L?X{0,3})(IX|IV|V?I{0,3})$",
    Pattern.CASE_INSENSITIVE
  )

  /**
   * Lower-case letters that Unicode decomposition does not turn into a base
   * letter plus accent, with their usual Latin transliteration.
   */
  private val SpecialLetters: Map[Char, String] = Map(
    'ø' -> "o", 'ß' -> "ss", 'æ' -> "ae", 'œ' -> "oe", 'ł' -> "l", 'đ' -> "d",
    'ð' -> "d", 'þ' -> "th", 'ħ' -> "h", 'ı' -> "i"
  )

  /**
   * Base of every text normalization: lower case independent of the JVM
   * locale, special letters transliterated (see {@code SpecialLetters}),
   * compatibility forms decomposed (NFKD: ligatures such as "ﬁ", full-width
   * and superscript characters) and accents removed. Letters of other
   * alphabets (Greek, Cyrillic, etc.) are kept. Punctuation and spaces are
   * kept.
   *
   * @param in text to fold
   * @return folded text
   */
  def foldText(in: String): String =
    val lower: String = in.toLowerCase(Locale.ROOT)
    val transliterated: String =
      if !lower.exists(SpecialLetters.contains) then lower
      else lower.flatMap(char => SpecialLetters.getOrElse(char, char.toString))
    Marks.matcher(Normalizer.normalize(transliterated, Form.NFKD)).replaceAll("")

  /**
   * Normalizes a string for comparison: folded text (see {@link foldText})
   * keeping only letters and digits.
   *
   * @param in input string to normalize
   * @return normalized string value
   */
  def normalizeStr(in: String): String =
    NonAlphanumeric.matcher(foldText(in.trim())).replaceAll("")

  /**
   * Normalizes text while preserving word boundaries for word-based
   * comparisons: folded text (see {@link foldText}) with every character
   * that is not a letter or digit replaced by a space.
   *
   * @param in input string to normalize
   * @return lowercase text with single spaces between words
   */
  def normalizeWordsStr(in: String): String =
    val onlyWords: String = NonAlphanumericOrSpace.matcher(foldText(in)).replaceAll(" ")
    Spaces.matcher(onlyWords).replaceAll(" ").trim

  /**
   * Converts a canonical Roman numeral to its Hindu-Arabic integer value.
   *
   * The accepted range is 1 through 3999. Input is trimmed and compared
   * case-insensitively; malformed numerals return {@code None}.
   *
   * @param string possible Roman numeral
   * @return converted integer, or {@code None} if the input is not a valid numeral
   */
  def roman2Indu(string: String): Option[Int] =
    Option(string).map(_.trim.toUpperCase(java.util.Locale.ROOT)).filter(value =>
      value.nonEmpty && RomanNumeral.matcher(value).matches()
    ).map: value =>
      val values: Map[Char, Int] = Map(
        'I' -> 1,
        'V' -> 5,
        'X' -> 10,
        'L' -> 50,
        'C' -> 100,
        'D' -> 500,
        'M' -> 1000
      )
      value.indices.map: index =>
        val current: Int = values(value(index))
        if index + 1 < value.length && current < values(value(index + 1)) then -current else current
      .sum

  /**
   * Splits the {@code sqlfs} parameter into SQL file paths. Commas may be
   * escaped as "\," (as some shells require); blank entries are dropped.
   *
   * @param sqlfs raw sqlfs parameter value, e.g. "a.sql, b.sql"
   * @return trimmed file paths, or a failure when the list has no file
   */
  def parseSqlFileList(sqlfs: String): Try[Seq[String]] =
    Try:
      val files: Seq[String] = sqlfs.replace("\\,", ",").split(" *, *").toSeq.map(_.trim).filter(_.nonEmpty)
      if files.isEmpty then throw IllegalArgumentException("Parameter sqlfs must contain at least one SQL file.")
      files

  /**
   * Creates (or extends) a Lucene index with every document of a producer.
   *
   * Only {@code fieldToIndex} is analyzed and searchable (stored as well); the
   * other fields are stored without indexing. A document whose indexed field is
   * blank is still added, without that field, and reported on standard error.
   * Progress is printed every 100,000 documents and the index is merged into a
   * single segment at the end.
   *
   * @param producer source of the documents to index
   * @param indexPath directory of the Lucene index
   * @param fieldToIndex field analyzed for the similarity searches
   * @param analyzer analyzer of {@code fieldToIndex}, normally an {@link dd.NGAnalyzer}
   * @param append true to add to an existing index, false to recreate it
   * @return failure when the index cannot be opened or written
   */
  def createLuceneIndex(producer: DocsProducer,
                        indexPath: String,
                        fieldToIndex: String,
                        analyzer: Analyzer,
                        append: Boolean = false): Try[Unit] =
    Try:
      val iPath: Path = new File(indexPath).toPath
      val directory: Directory = FSDirectory.open(iPath)
      val openMode: IndexWriterConfig.OpenMode =
        if append then IndexWriterConfig.OpenMode.CREATE_OR_APPEND
        else IndexWriterConfig.OpenMode.CREATE
      val config: IndexWriterConfig = new IndexWriterConfig(analyzer).setOpenMode(openMode)
      val iwriter: IndexWriter = new IndexWriter(directory, config)

      producer.getDocuments.zipWithIndex.foreach:
        case (dc, idx) =>
          if idx % 100_000 == 0 then println(s"+++$idx")

          /**
           * Reads one field value from the current Lucene document.
           *
           * @param fieldName field name to read
           * @return first field value, or an empty string
           */
          def documentFieldValue(fieldName: String): String =
            dc.fields.collectFirst:
              case (name, value) if name == fieldName => value
            .getOrElse("")

          val documentLabel: String =
            val documentId: String = documentFieldValue("id").trim
            if documentId.nonEmpty then s"id=$documentId"
            else
              val documentTitle: String = documentFieldValue("title").trim
              if documentTitle.nonEmpty then s"title=$documentTitle"
              else s"document=${dc.toString}"

          val lucDoc: document.Document = dc.fields.foldLeft(new org.apache.lucene.document.Document()):
            case (ldoc, (fldName, fldValue)) =>
              if fldName.equals(fieldToIndex) then
                if fldValue.trim.isEmpty then Console.err.println(s"Error indexing document field is empty. $documentLabel")
                else ldoc.add(new TextField(fldName, fldValue, Field.Store.YES))
              else ldoc.add(new StoredField(fldName, fldValue))
              ldoc

          iwriter.addDocument(lucDoc)

      iwriter.forceMerge(1)
      iwriter.close()
      directory.close()

  /**
   * Converts a Lucene document into the internal document model, keeping every
   * stored field (repeated fields included) in index order.
   *
   * @param ldoc Lucene document read from an index
   * @return document with the (name, string value) pairs of the stored fields
   */
  def doc2doc(ldoc: org.apache.lucene.document.Document): Document =
    val fields: Seq[(String, String)] = ldoc.iterator.asScala.map:
      field => field.name() -> field.stringValue()
    .toSeq
    Document(fields)

  /**
   * Converts an internal document into a JSON object. Values of a repeated
   * field are grouped into an array; values that start with "[" or "{" and
   * parse as JSON are embedded as JSON, the others become trimmed strings.
   *
   * @param doc document to serialize
   * @param allFldsAreArray true to emit every field as an array, false to emit
   *                        single-valued fields as plain values
   * @return JSON object with one key per field name
   */
  def doc2json(doc: Document,
               allFldsAreArray: Boolean = false): JsValue =
    val map1: Map[String, Seq[JsValue]] = doc.fields.foldLeft(Map[String, Seq[JsValue]]()):
      case (mp, (k,v)) =>
        val vT: String = v.trim
        val field: JsValue =
          if vT.startsWith("[") || vT.startsWith("{") then
            Try(Json.parse(vT)) match
              case Success(json) => json
              case Failure(_) => JsString(vT)
          else JsString(vT)
        mp + (k -> mp.getOrElse(k, Seq[JsValue]()).appended(field))

    val map2: Map[String, JsArray] = map1.map:
      case (k, seq) => k -> JsArray(seq)

    val seq1: Seq[(String, JsArray)] = map2.toSeq
    val seq2: Seq[(String, JsValue)] =
      if allFldsAreArray then seq1
      else
        seq1.map:
          case (k, seq) =>
            if seq.value.length == 1 then k -> seq.value.head
            else k -> seq

    JsObject(seq2)
