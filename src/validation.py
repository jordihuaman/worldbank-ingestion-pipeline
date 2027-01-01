from pydantic import BaseModel, Field, ValidationError as PydanticValidationError
from src.exceptions import ValidationError


class WorldBankRecord(BaseModel):
    country_id: str = Field(min_length=2)
    country_name: str = Field(min_length=1)
    indicator_id: str = Field(min_length=1)
    year: int = Field(ge=1900, le=2100)
    value: float | None = None
    ingestion_date: str = Field(min_length=10)


def validate_records(
    raw_records: list[dict],
    max_null_ratio: float = 0.5,
) -> list[dict]:
    if not raw_records:
        raise ValidationError("El lote está vacío (0 registros).")

    validated: list[dict] = []
    for idx, row in enumerate(raw_records):
        try:
            model = WorldBankRecord(**row)
            validated.append(model.model_dump())
        except PydanticValidationError as exc:
            raise ValidationError(f"Fila {idx} inválida: {exc}") from exc

    null_count = sum(1 for r in validated if r["value"] is None)
    null_ratio = null_count / len(validated)
    if null_ratio > max_null_ratio:
        raise ValidationError(
            f"Demasiados nulos en 'value': {null_ratio:.0%} (máximo permitido: {max_null_ratio:.0%})"
        )

    return validated