from pyspark.sql import DataFrame
from pyspark.sql.functions import expr, col


def anonymize_text(df: DataFrame) -> DataFrame:
    """
    Apply Scala-based text anonymization UDF to a DataFrame.
    Requires columns: text, per_entities, regex_pii.
    Produces anonymized_text and pii_hash_map.
    """

    df = df.withColumn(
        "anon",
        expr(
            "anonymize_text_scala(text, per_entities, regex_pii, CAST(0.0 AS DOUBLE))"
        ),
    ).withColumn("anonymized_text", col("anon.anonymized_text")) \
     .withColumn("pii_hash_map", col("anon.hash_map")) \
     .drop("anon")

    return df
