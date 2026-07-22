import hashlib
import json
import uuid
from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from stefania_pipeline.models import IngestedRecord


def checksum(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def load_record(
    session: Session,
    *,
    run_id: uuid.UUID,
    source_name: str,
    source_row: int,
    payload: dict[str, Any],
) -> bool:
    statement = (
        insert(IngestedRecord)
        .values(
            run_id=run_id,
            source_name=source_name,
            source_row=source_row,
            checksum=checksum(payload),
            payload=payload,
        )
        .on_conflict_do_nothing(constraint="uq_record_source")
        .returning(IngestedRecord.id)
    )
    return session.execute(statement).scalar_one_or_none() is not None
