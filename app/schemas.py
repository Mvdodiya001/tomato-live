import json
import math
from datetime import datetime
from typing import Any, Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator, model_validator

RoleType = Literal["customer", "restaurant", "rider", "admin"]
OrderStatusType = Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]


def _assert_no_null_bytes(val: Any) -> None:
    if isinstance(val, str):
        if "\x00" in val:
            raise ValueError("Null bytes are not permitted")
    elif isinstance(val, list | tuple):
        for item in val:
            _assert_no_null_bytes(item)
    elif isinstance(val, dict):
        for k, v in val.items():
            _assert_no_null_bytes(k)
            _assert_no_null_bytes(v)


class StrictBaseModel(BaseModel):
    @model_validator(mode="after")
    def reject_null_bytes(self) -> "StrictBaseModel":
        for name in type(self).model_fields:
            _assert_no_null_bytes(getattr(self, name, None))
        if self.model_extra:
            _assert_no_null_bytes(self.model_extra)
        return self


class Coordinates(StrictBaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0, allow_inf_nan=False)
    lng: float = Field(..., ge=-180.0, le=180.0, allow_inf_nan=False)


# --- Auth ---
class RegisterRequest(StrictBaseModel):
    email: str = Field(..., min_length=3, max_length=255)
    password: str = Field(..., min_length=6, max_length=128)
    role: RoleType = "customer"
    name: str = Field(..., min_length=1, max_length=120)
    # Optional role-specific fields
    capacity: int = Field(default=2, ge=1, le=10)
    lat: float | None = Field(default=None, ge=-90.0, le=90.0, allow_inf_nan=False)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0, allow_inf_nan=False)

    @field_validator("email")
    @classmethod
    def validate_email_format(cls, v: str) -> str:
        cleaned = v.strip().lower()
        if any(ch.isspace() for ch in cleaned) or "@" not in cleaned:
            raise ValueError("Invalid email address")
        local, domain = cleaned.split("@", 1)
        if not local or not domain or "." not in domain or "@" in domain:
            raise ValueError("Invalid email address")
        return cleaned

    @field_validator("name")
    @classmethod
    def validate_non_blank_name(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("Name cannot be blank")
        return cleaned

    @field_validator("lat", "lng")
    @classmethod
    def validate_finite_opt_coord(cls, v: float | None) -> float | None:
        if v is not None and not math.isfinite(v):
            raise ValueError("Coordinate must be a finite number")
        return v


class LoginRequest(StrictBaseModel):
    email: str = Field(..., min_length=1, max_length=255)
    password: str = Field(..., min_length=1, max_length=256)


class AuthResponse(BaseModel):
    id: str
    email: str
    role: RoleType
    name: str
    token: str


# --- Eval Actors Test Hook ---
class EvalActorsRequest(StrictBaseModel):
    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=200)
    customers: int = Field(default=0, ge=0, le=500)
    near: Coordinates = Field(default_factory=lambda: Coordinates(lat=12.9716, lng=77.5946))
    rider_capacity: int = Field(default=2, ge=1, le=10)


class EvalRiderActor(BaseModel):
    id: str
    token: str
    capacity: int


class EvalSimpleActor(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderActor]
    restaurants: list[EvalSimpleActor]
    customers: list[EvalSimpleActor]


# --- Orders ---
class OrderItemInput(StrictBaseModel):
    model_config = ConfigDict(extra="allow")
    name: str = Field(default="Item", min_length=1, max_length=160)
    quantity: int = Field(default=1, ge=1, le=100)
    price: float = Field(default=100.0, ge=0.0, le=1_000_000.0, allow_inf_nan=False)

    @field_validator("name")
    @classmethod
    def validate_non_blank_item_name(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("Item name cannot be blank")
        return cleaned

    @field_validator("price")
    @classmethod
    def validate_finite_price(cls, v: float) -> float:
        if not math.isfinite(v):
            raise ValueError("Price must be a finite number")
        return v

    @model_validator(mode="after")
    def limit_extra_size(self) -> "OrderItemInput":
        if self.model_extra and len(json.dumps(self.model_extra, default=str)) > 4096:
            raise ValueError("Item extra metadata exceeds 4096 bytes")
        return self


class CreateOrderRequest(StrictBaseModel):
    restaurant_id: str = Field(..., min_length=1, max_length=128)
    items: list[OrderItemInput] = Field(default_factory=list, max_length=100)
    total: float | None = Field(default=None, ge=0.0, le=10_000_000.0, allow_inf_nan=False)
    delivery_location: Coordinates | None = None
    dropoff_lat: float | None = Field(default=None, ge=-90.0, le=90.0, allow_inf_nan=False)
    dropoff_lng: float | None = Field(default=None, ge=-180.0, le=180.0, allow_inf_nan=False)

    @field_validator("total", "dropoff_lat", "dropoff_lng")
    @classmethod
    def validate_finite_order_numbers(cls, v: float | None) -> float | None:
        if v is not None and not math.isfinite(v):
            raise ValueError("Value must be a finite number")
        return v

    @model_validator(mode="after")
    def compute_total_if_missing(self) -> "CreateOrderRequest":
        if self.items:
            items_total = round(sum(i.price * i.quantity for i in self.items), 2)
            if self.total is None:
                self.total = items_total
            elif abs(self.total - items_total) > 0.01:
                raise ValueError(f"Provided total ({self.total}) does not match items sum ({items_total})")
        elif self.total is None:
            self.total = 0.0
        return self


class UpdateOrderStatusRequest(StrictBaseModel):
    status: OrderStatusType
    reason: str | None = Field(default=None, max_length=500)

    @field_validator("status", mode="before")
    @classmethod
    def uppercase_status(cls, v: Any) -> Any:
        if isinstance(v, str):
            return v.upper()
        return v


class OrderResponse(BaseModel):
    id: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None = None
    status: str
    payment_status: str
    total: float
    items: list[dict[str, Any]]
    pickup_lat: float
    pickup_lng: float
    dropoff_lat: float
    dropoff_lng: float
    batch_group_id: str | None = None
    is_batched: bool = False
    surge_multiplier: float = 1.0
    eta_minutes: float | None = None
    created_at: datetime
    updated_at: datetime


# --- Riders & Offers ---
class RiderLocationPing(StrictBaseModel):
    model_config = ConfigDict(populate_by_name=True)

    lat: float = Field(..., ge=-90.0, le=90.0, allow_inf_nan=False, validation_alias=AliasChoices("lat", "latitude"))
    lng: float = Field(..., ge=-180.0, le=180.0, allow_inf_nan=False, validation_alias=AliasChoices("lng", "longitude"))
    speed_kmh: float | None = Field(default=None, ge=0.0, le=150.0, allow_inf_nan=False)
    heading: float | None = Field(default=None, ge=0.0, le=360.0, allow_inf_nan=False)


class RiderStatusResponse(BaseModel):
    id: str
    capacity: int
    active_orders: int
    online: bool
    location: dict[str, Any] | None = None
    seconds_since_ping: float | None = None


class RiderOfferItem(BaseModel):
    offer_id: str
    order_id: str
    status: str
    distance_km: float | None = None
    is_batched: bool = False
    surge_multiplier: float = 1.0
    expires_at: datetime


class RiderOffersResponse(BaseModel):
    offers: list[RiderOfferItem]


class AcceptOfferResponse(BaseModel):
    offer_id: str
    order_id: str
    rider_id: str
    status: str
    rider_active_orders: int
    rider_capacity: int
    is_batched: bool = False
    batch_group_id: str | None = None


class RejectOfferResponse(BaseModel):
    offer_id: str
    order_id: str
    rider_id: str
    status: str
    requeued: bool = False


# --- Payments Webhook ---
class PaymentWebhookData(StrictBaseModel):
    order_id: str = Field(..., min_length=1, max_length=36)
    amount: float | None = Field(default=None, ge=0.0, le=1_000_000_000.0, allow_inf_nan=False)


class PaymentWebhookPayload(StrictBaseModel):
    id: str = Field(..., min_length=1, max_length=255)
    type: str = Field(..., min_length=1, max_length=64)
    data: PaymentWebhookData


# --- AI Support ---
class SupportAskRequest(StrictBaseModel):
    model_config = ConfigDict(populate_by_name=True)

    order_id: str | None = Field(default=None, max_length=128)
    question: str = Field(
        ...,
        min_length=1,
        max_length=1000,
        validation_alias=AliasChoices("question", "message", "query", "prompt", "text"),
    )


class DelayClassification(BaseModel):
    reason: str
    severity: Literal["none", "low", "medium", "high"]
    summary: str
    evidence: dict[str, Any]


class SupportAskResponse(BaseModel):
    answer: str
    order_id: str
    grounded_status: str
    payment_status: str
    eta_minutes: float | None = None
    delay_classification: DelayClassification
    tools_used: list[str]
    model_used: str
