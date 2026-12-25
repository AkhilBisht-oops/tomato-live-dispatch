from datetime import datetime
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AliasChoices, BaseModel, Field, model_validator

Money = Annotated[Decimal, Field(gt=0, decimal_places=2, max_digits=14)]
Count = Annotated[int, Field(ge=0, le=500, strict=True)]


class Point(BaseModel):
    lat: float = Field(ge=-90, le=90, strict=True)
    lng: float = Field(ge=-180, le=180, strict=True)


class Actors(BaseModel):
    riders: Count = 0
    restaurants: Count = 0
    customers: Count = 0
    near: Point
    rider_capacity: int = Field(2, ge=1, le=20, strict=True)


class MenuPrice(BaseModel):
    price: Money


class Item(BaseModel):
    name: str | None = Field(None, max_length=200)
    item_id: str | int | None = None
    quantity: int = Field(
        1, ge=1, le=1000, strict=True, validation_alias=AliasChoices("quantity", "qty")
    )
    price: Money = Field(validation_alias=AliasChoices("price", "unit_price"))


class NewOrder(BaseModel):
    restaurant_id: UUID
    items: list[Item] = Field(default_factory=list, max_length=100)
    total: Money | None = Field(None, validation_alias=AliasChoices("total", "amount"))
    delivery_location: Point | None = Field(
        None,
        validation_alias=AliasChoices(
            "delivery_location", "dropoff", "delivery", "dropoff_location", "customer_location"
        ),
    )

    @model_validator(mode="after")
    def pricing(self):
        if self.items:
            computed = sum(i.price * i.quantity for i in self.items)
            if computed >= 10**12 or self.total is not None and self.total != computed:
                raise ValueError("Item prices and total do not match or exceed the limit")
            self.total = computed
        if self.total is None:
            raise ValueError("Provide total or priced items")
        return self


class Transition(BaseModel):
    status: Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]


class BatchPickup(BaseModel):
    order_ids: tuple[UUID, UUID]


class RefundConfirmation(BaseModel):
    reference: str = Field(min_length=1, max_length=200, pattern=r"^\S+$")


class PaymentData(BaseModel):
    order_id: UUID
    amount: Money


class Payment(BaseModel):
    id: str = Field(min_length=1, max_length=200, pattern=r"^[^\s\x00]+$")
    type: Literal["payment.succeeded"]
    data: PaymentData


class Question(BaseModel):
    order_id: UUID
    question: str = Field(
        min_length=1,
        max_length=500,
        pattern=r"\S",
        validation_alias=AliasChoices("question", "message", "query"),
    )


class ActorToken(BaseModel):
    id: UUID
    token: str


class RiderToken(ActorToken):
    capacity: int


class ActorGroup(BaseModel):
    riders: list[RiderToken]
    restaurants: list[ActorToken]
    customers: list[ActorToken]


class OrderView(BaseModel):
    id: UUID
    customer_id: UUID
    restaurant_id: UUID
    rider_id: UUID | None
    status: str
    total: float
    paid: bool
    refund_status: Literal["NONE", "PENDING", "REFUNDED"]
    refunded_at: datetime | None
    created_at: datetime
    ready_at: datetime | None
    assigned_at: datetime | None


class LocationAck(BaseModel):
    rider_id: UUID
    seen_at: datetime


class Offer(BaseModel):
    offer_id: UUID
    order_id: UUID


class Inbox(BaseModel):
    offers: list[Offer]
