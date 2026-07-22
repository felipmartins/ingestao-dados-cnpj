import re
import unicodedata
from typing import Any

NON_WORD = re.compile(r"[^a-z0-9]+")


def normalize_key(value: str) -> str:
    ascii_value = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode()
    return NON_WORD.sub("_", ascii_value.lower()).strip("_")


def clean_value(value: Any) -> Any:
    if isinstance(value, str):
        stripped = value.strip()
        return stripped if stripped else None
    if isinstance(value, dict):
        return {normalize_key(str(key)): clean_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [clean_value(item) for item in value]
    return value


def transform_record(record: dict[str, Any]) -> dict[str, Any]:
    return {normalize_key(str(key)): clean_value(value) for key, value in record.items()}
