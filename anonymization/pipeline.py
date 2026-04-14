from typing import List

from pyspark.ml import Pipeline
from pyspark.sql import DataFrame
from pyspark.sql import functions as f
from sparknlp.annotator import (
    NerConverter,
    RegexMatcher,
    SentenceDetectorDLModel,
    Tokenizer,
    XlmRoBertaForTokenClassification,
)

# Spark NLP
from sparknlp.base import DocumentAssembler


def preprocess_at_spacing(df: DataFrame) -> DataFrame:
    """
    Pre-NER preprocessing: Insert a space after '@' when it starts a word
    (start-of-string or after whitespace), only if the next character is non-space.

    Why this matters for NER:
    Most Named Entity Recognition models are trained on clean, natural-language text
    where entity mentions are not prefixed with social-media-style markers like '@'.
    When '@' is directly adjacent to a name (e.g., '@peter'), the tokenization and
    contextual embeddings can be disrupted, causing the model to:
      • Fail to recognize the following token as a PERSON entity
      • Misclassify the entire '@mention' as an unknown or OOV token
      • Lose boundary precision for span-based extraction

    By separating '@' from the name ('@ peter'), we preserve the mention marker
    for downstream use while allowing the NER model to process the name token
    in a format closer to its training distribution.

    Examples:
      '@peter and @anna'      -> '@ peter and @ anna'
      'hi @peter, ping @mike' -> 'hi @ peter, ping @ mike'
      'email a@b.com'         -> unchanged (not word-start; email addresses preserved)
    """
    # Pass 1: start-of-string occurrences
    df = df.withColumn("text", f.regexp_replace("text", r"^@(?=\S)", "@ "))
    # Pass 2: occurrences after whitespace
    df = df.withColumn("text", f.regexp_replace("text", r"(?<=\s)@(?=\S)", "@ "))
    return df


def postprocess_unspace_any_redacted(df: DataFrame) -> DataFrame:
    """
    Post-NER: Remove space between '@' and any prefix ending with '_redacted('.
    Examples:
      '@ x_redacted(foo)' -> '@x_redacted(foo)'
      '@ r_redacted(bar)' -> '@r_redacted(bar)'
      '@ something_redacted(anything)' -> '@something_redacted(anything)'
    """
    df = df.withColumn("text", f.regexp_replace("text", r"@\s+(?=\S+_redacted\()", "@"))
    # Matches '@ ' followed by any chars ending with '_redacted('
    return df


def pii_pipeline(df: DataFrame, PII_REGEX_RULES: List) -> DataFrame:
    """
    Build and run a minimal Spark NLP PII pipeline.

    Parameters
    ----------
    df : pyspark.sql.DataFrame
        Input DataFrame with a 'text' column.
    PII_REGEX_RULES : List
        Regex rules for RegexMatche.

    Returns
    -------
    pyspark.sql.DataFrame
        Transformed DataFrame with 'entities' (NER chunks)
        and 'regex_pii' (regex matches).
    """

    documentAssembler = DocumentAssembler().setInputCol("text").setOutputCol("document")

    sentenceDetector = (
        SentenceDetectorDLModel.pretrained("sentence_detector_dl", "en")
        .setInputCols(["document"])
        .setOutputCol("sentence")
    )

    tokenizer = Tokenizer().setInputCols(["sentence"]).setOutputCol("token")
    tokenClassifier = (
        XlmRoBertaForTokenClassification.pretrained(
            "xlm_roberta_token_classifier_ner_40_lang", "xx"
        )
        .setInputCols(["sentence", "token"])
        .setOutputCol("ner")
        .setCaseSensitive(True)
        .setMaxSentenceLength(512)
    )

    nerConverter = (
        NerConverter()
        .setInputCols(["sentence", "token", "ner"])
        .setOutputCol("entities")
        .setPreservePosition(True)
    )

    regexMatcher = (
        RegexMatcher()
        .setInputCols(["document"])
        .setOutputCol("regex_pii")
        .setStrategy("MATCH_ALL")
        .setDelimiter("@@")
        .setRules(PII_REGEX_RULES)
    )

    pipeline = Pipeline(
        stages=[
            documentAssembler,
            sentenceDetector,
            tokenizer,
            tokenClassifier,
            nerConverter,
            regexMatcher,
        ]
    )

    model = pipeline.fit(df)
    result_df = model.transform(df)
    return result_df


def filter_entities(df: DataFrame) -> DataFrame:
    """
    Filter NER chunks in 'entities' column to keep only person-like labels.
    Adds a new column 'per_entities' with filtered results.
    """
    df = df.withColumn(
        "per_entities",
        f.expr("filter(entities, x -> x.metadata.entity in ('PER','PERSON','R'))"),
    )
    return df
