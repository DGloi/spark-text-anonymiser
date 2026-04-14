package anonymizer

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types._
import java.security.MessageDigest
import scala.collection.mutable.{ListBuffer, Set => MutableSet, LinkedHashMap}
import scala.util.Try

/**
 * Text anonymization utility that redacts sensitive information using:
 * - Regular expression patterns (e.g., emails, phone numbers)
 * - Named Entity Recognition (NER) model outputs (e.g., PERSON, LOCATION)
 *
 * Returns both anonymized text AND a hash map for reversible auditing.
 */
object TextAnonymizer {

  private case class CandidateSpan(
    start: Int,
    end: Int,
    label: String,
    original: String,
    source: String // "regex" or "ner"
  )

  private case class FinalSpan(
    start: Int,
    end: Int,
    label: String,
    original: String
  )

  private def sha256Short(s: String): String = {
    val hash = MessageDigest.getInstance("SHA-256").digest(s.getBytes("UTF-8"))
    hash.map(b => f"$b%02x").mkString.take(8)
  }

  /**
   * Core routine: returns (anonymized_text, hash_map)
   */
  private def anonymizeTextWithMap(
      text: String,
      entities: Seq[Row],
      regexMatches: Seq[Row],
      confidenceThreshold: Double
  ): (String, Map[String, String]) = {
    if (text == null || text.isEmpty) return (text, Map.empty)

    val spans = ListBuffer[CandidateSpan]()

    // ---------------------------------------------------------------------------
    // STEP 1: Ingest Regex matches
    // ---------------------------------------------------------------------------
    if (regexMatches != null) {
      for (matchRow <- regexMatches) {
        try {
          val begin = matchRow.getAs[Int]("begin")
          val end = matchRow.getAs[Int]("end")
          val metadata = matchRow.getAs[Map[String, String]]("metadata")
          if (metadata != null && begin >= 0 && end < text.length && begin <= end) {
            val label = metadata.getOrElse("identifier", "").trim
            if (label.nonEmpty) {
              val original = text.substring(begin, end + 1)
              spans += CandidateSpan(begin, end, label, original, "regex")
            }
          }
        } catch { case _: Exception => }
      }
    }

    // ---------------------------------------------------------------------------
    // STEP 2: Ingest NER matches
    // ---------------------------------------------------------------------------
    if (entities != null) {
      for (entRow <- entities) {
        try {
          val begin = entRow.getAs[Int]("begin")
          val end = entRow.getAs[Int]("end")
          val result = entRow.getAs[String]("result")
          val metadata = entRow.getAs[Map[String, String]]("metadata")
          if (metadata != null && begin >= 0 && end < text.length && begin <= end) {
            val label = metadata.getOrElse("entity", "").trim
            val confidence = Try(metadata.getOrElse("confidence", "0.0").toDouble).getOrElse(0.0)
            if (label.nonEmpty && confidence > confidenceThreshold) {
              val original = if (result != null) result else text.substring(begin, end + 1)
              spans += CandidateSpan(begin, end, label, original, "ner")
            }
          }
        } catch { case _: Exception => }
      }
    }

    if (spans.isEmpty) return (text, Map.empty)

    // ---------------------------------------------------------------------------
    // STEP 3: Clip NER to non-Regex regions
    // ---------------------------------------------------------------------------
    val regexIntervals = spans
      .filter(_.source == "regex")
      .map(s => (s.start, s.end))
      .toList
      .sortBy(_._1)

    def subtractIntervals(fromStart: Int, fromEnd: Int, blockers: List[(Int, Int)]): List[(Int, Int)] = {
      if (blockers.isEmpty) return List((fromStart, fromEnd))
      var currentStart = fromStart
      val result = ListBuffer[(Int, Int)]()
      for ((blkStart, blkEnd) <- blockers) {
        if (blkEnd < currentStart) {
          // skip
        } else if (blkStart > fromEnd) {
          if (currentStart <= fromEnd) result += ((currentStart, fromEnd))
          currentStart = fromEnd + 1
        } else {
          if (currentStart < blkStart) result += ((currentStart, blkStart - 1))
          currentStart = math.max(currentStart, blkEnd + 1)
          if (currentStart > fromEnd) return result.toList
        }
      }
      if (currentStart <= fromEnd) result += ((currentStart, fromEnd))
      result.toList
    }

    // ---------------------------------------------------------------------------
    // STEP 4: Build final spans
    // ---------------------------------------------------------------------------
    val finalSpans = ListBuffer[FinalSpan]()

    // Regex: all included
    spans.filter(_.source == "regex").foreach { span =>
      finalSpans += FinalSpan(span.start, span.end, span.label, span.original)
    }

    // NER: only non-Regex fragments
    spans.filter(_.source == "ner").foreach { span =>
      val frags = subtractIntervals(span.start, span.end, regexIntervals)
      frags.foreach { case (s, e) =>
        finalSpans += FinalSpan(s, e, span.label, text.substring(s, e + 1))
      }
    }

    if (finalSpans.isEmpty) return (text, Map.empty)

    // ---------------------------------------------------------------------------
    // STEP 5: Dedupe
    // ---------------------------------------------------------------------------
    val seen = MutableSet[(Int, Int, String)]()
    val uniqueSpans = ListBuffer[FinalSpan]()
    for (span <- finalSpans) {
      val key = (span.start, span.end, span.label)
      if (!seen(key)) {
        seen += key
        uniqueSpans += span
      }
    }

    if (uniqueSpans.isEmpty) return (text, Map.empty)

    // ---------------------------------------------------------------------------
    // STEP 6: Replace right-to-left + build hash map
    // ---------------------------------------------------------------------------
    var result = text
    val hashMap = LinkedHashMap[String, String]() // preserves first-seen order

    for (span <- uniqueSpans.sortBy(-_.start)) {
      if (span.start >= 0 && span.end < result.length && span.start <= span.end) {
        val shortHash = sha256Short(span.original)
        // Only record first occurrence of each hash
        if (!hashMap.contains(shortHash)) {
          hashMap.put(shortHash, span.original)
        }
        val placeholder = s"${span.label.toLowerCase}_redacted($shortHash) "
        result = result.substring(0, span.start) + placeholder + result.substring(span.end + 1)
      }
    }

    (result, hashMap.toMap)
  }

  /**
   * Registers a UDF that returns a STRUCT with:
   *   - anonymized_text: STRING
   *   - hash_map: MAP<STRING, STRING>
   */
  def registerUDF(spark: SparkSession): Unit = {
    val returnType = StructType(Seq(
      StructField("anonymized_text", StringType, nullable = true),
      StructField("hash_map", MapType(StringType, StringType, valueContainsNull = false), nullable = true)
    ))

    spark.udf.register(
      "anonymize_text_scala",
      (text: String, entities: Seq[Row], regexMatches: Seq[Row], threshold: Any) => {
        // Handle BigDecimal → Double safely
        val confThresh = threshold match {
          case d: Double => d
          case bd: java.math.BigDecimal => bd.doubleValue()
          case f: Float => f.toDouble
          case _ => 0.0
        }
        val (anonText, hashMap) = anonymizeTextWithMap(text, entities, regexMatches, confThresh)
        Row(anonText, hashMap)
      },
      returnType
    )
  }
}
