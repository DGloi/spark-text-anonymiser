from pyspark.sql import SparkSession, DataFrame
from .pipeline import (
    preprocess_at_spacing,
    postprocess_unspace_any_redacted,
    pii_pipeline,
    filter_entities
)
from .rules import PII_REGEX_RULES
from .udf import anonymize_text


def ensure_anonymization_udf_registered(spark: SparkSession) -> None:
    spark._jvm.com.simcorp.anonymizers.TextAnonymizer.registerUDF(spark._jsparkSession)


def anonymize_texts(spark: SparkSession, df: DataFrame) -> DataFrame:
    """
    Run the full PII anonymization pipeline over a DataFrame of texts.

    This function expects an input DataFrame that contains a string column named
    **`text`**. It applies a combined regex + NER process to detect personally
    identifiable information (PII) such as **emails**, **phone numbers**, and **names**,
    then replaces those spans with deterministic placeholders and produces a
    reversible audit map.

    Processing steps:
      1. **pii_pipeline**: Uses `PII_REGEX_RULES` to find regex-based PII (e.g.,
         emails, phone numbers) and attaches matches to the DataFrame.
      2. **filter_entities**: Filters/normalizes NER outputs (e.g., PERSON labels)
         to keep high-confidence entities and prepare them for anonymization.
      3. **anonymize_text**: Invokes the Scala UDF via `expr(...)` to merge regex
         and NER spans, clip overlaps, and replace matched spans with placeholders.

    Output:
      The returned DataFrame includes two new columns:
        - **`anonymized_text`**: The input `text` with sensitive spans replaced by
          placeholders of the form `<label>_redacted(<8-hex-hash>)`.
        - **`hash_map`**: A `MAP<STRING, STRING>` that maps the short SHA-256 hash
          prefix (8 hex chars) to the **original** redacted string, enabling
          reversible auditing.

    Requirements:
      - Input column **`text`** must exist and be of type `STRING`.
      - `PII_REGEX_RULES` must be defined and consumable by `pii_pipeline`.
      - The Scala UDF
      `com.simcorp.anonymizers.TextAnonymizer.registerUDF(spark._jsparkSession)`
        must be callable by `ensure_udf_registered`. Which means, the jar file
        simcorp-anonymizers_2.12-1.0.0.jar needs to be installed on the work cluster.

    Args:
        spark (SparkSession): Active Spark session used to register and call the UDF.
        df (DataFrame): Input DataFrame containing a `text` column. Intermediate
            columns required/created by `pii_pipeline` and `filter_entities` are
            handled internally (e.g., `regex_pii`, `per_entities`).

    Returns:
        DataFrame: The input DataFrame with:
            - `anonymized_text` (STRING)
            - `hash_map` (MAP<STRING, STRING>)

    Raises:
        AnalysisException: If `text` column is missing or has incompatible type.
        Py4JJavaError: If the Scala UDF cannot be registered or invoked.

    Notes:
        - Indices used by the UDF are inclusive and are managed
        internally by the pipeline.
        - Regex has precedence; overlapping NER spans are clipped to non-regex regions.
        - Placeholders end with a space to preserve token boundaries.
    """
    ensure_anonymization_udf_registered(spark=spark)

    df = preprocess_at_spacing(df=df)

    df = pii_pipeline(
        df=df,
        PII_REGEX_RULES=PII_REGEX_RULES
    )

    df = filter_entities(df=df)
    df = anonymize_text(df=df)

    df = postprocess_unspace_any_redacted(df=df)
    return df
