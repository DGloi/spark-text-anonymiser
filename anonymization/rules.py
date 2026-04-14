PII_REGEX_RULES = [
    # EMAIL
    r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}@@EMAIL",

    # PHONE — supports optional extension like (123) or (52769)
    # US/Canada (strict)
    r"\+\d{1,3}\s\d{3}\s\d{3}\s\d{4}(?:\s\(\d{3,6}\))?@@PHONE",
    r"\+\d{1,3}\s\d{3}-\d{3}-\d{4}(?:\s\(\d{3,6}\))?@@PHONE",
    r"\+\d{1,3}\s\(\d{3}\)\s\d{3}-\d{4}(?:\s\(\d{3,6}\))?@@PHONE",
    r"\+\d{1,3}\s\d{3}\.\d{3}\.\d{4}(?:\s\(\d{3,6}\))?@@PHONE",

    # International flexible patterns
    r"\+\d{1,3}\s\d{1,4}\s\d{3,7}\s\d{4,8}(?:\s\(\d{3,6}\))?@@PHONE",
    r"\+\d{1,3}\s\d{1,4}\s\d{7,10}(?:\s\(\d{3,6}\))?@@PHONE",
    r"\+\d{1,3}\s\d{2,3}\s\d{2,3}\s\d{2,3}(?:\s\(\d{3,6}\))?@@PHONE",
    r"\+\d{9,15}@@PHONE",

    # IBAN
    r"\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b@@IBAN",
]
