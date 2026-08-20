import uuid
from datetime import datetime, timezone

from pydantic import BaseModel, Field


class TransactionIn(BaseModel):
    user_id: str
    card_id: str
    amount: float
    currency: str = "USD"
    merchant_category: str
    country: str
    home_country: str
    # ground-truth label, only ever populated by the synthetic data generator
    # to bootstrap model training — never present on real live traffic
    is_fraud: bool | None = None


class Transaction(TransactionIn):
    transaction_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    def kafka_key(self) -> str:
        return self.card_id
