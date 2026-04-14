
# TextAnonymizer (Scala) — README

A small utility for **text anonymization** that merges **regex-based** matches and **NER model** outputs, producing:

- An **anonymized text** with placeholders for each redaction
- A **hash map** to enable reversible auditing (maps short hashes → original strings)

This is implemented as a Spark UDF so you can call it from **Scala**, **SQL**, or **PySpark (via Py4J)**.

---

## Key Features

- **Dual sources** of sensitive spans: Regex matches and NER detections
- **Clipping logic**: NER fragments are trimmed to avoid overwriting regex-matched regions
- **Deterministic placeholders** using short SHA‑256 hashes
- **Order-preserving hash map** for first occurrence of each redacted value
- **Confidence threshold** for NER filtering
- **Safe index handling** and de-duplication of spans

---

## How It Works (Pipeline)

1. **Collect candidate spans**
   - Regex: `(begin, end, metadata.identifier)`
   - NER: `(begin, end, result, metadata.entity, metadata.confidence)`
2. **Validate** bounds (`begin >= 0`, `end < text.length`, `begin <= end`) and presence of labels
3. **Clip** NER spans against regex intervals so regex takes precedence
4. **Build final spans**: keep regex fully; add NER fragments outside regex regions
5. **De-duplicate** by `(start, end, label)`
6. **Replace from right-to-left** in the string with placeholders to avoid index shifts
7. **Emit output**
   - `anonymized_text`: text with placeholders like `r_redacted(0123abcd) `
   - `hash_map`: map of `shortHash → original`

> **Index semantics**: `begin` and `end` are **inclusive character offsets**. The code uses `substring(begin, end + 1)`.

---

## Placeholder Format

```text
<lowercase-label>_redacted(<8-hex SHA-256 prefix>)
```
## Implementation on Pyspark.

With `simcorp-anonymizers_2.12-(version).jar` installed on your machine, have this line in your python file.

``` jvm.com.simcorp.anonymizers.TextAnonymizer.registerUDF(spark._jsparkSession)```