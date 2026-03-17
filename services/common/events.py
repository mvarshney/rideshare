from pydantic import BaseModel, Field
from typing import Literal, Optional
from datetime import datetime
import uuid


class TripEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: Literal[
        "TripRequested", "TripMatched", "TripStarted",
        "TripCompleted", "TripCancelled"
    ]
    trip_id: str
    rider_id: str
    driver_id: Optional[str] = None
    pickup_lat: float
    pickup_lng: float
    dropoff_lat: Optional[float] = None
    dropoff_lng: Optional[float] = None
    fare_cents: Optional[int] = None
    zone_id: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    metadata: dict = {}


class LocationPing(BaseModel):
    driver_id: str
    lat: float
    lng: float
    timestamp: datetime = Field(default_factory=datetime.utcnow)


class ChargeTask(BaseModel):
    trip_id: str
    rider_id: str
    amount_cents: int
    idempotency_key: str
    attempt: int = 1


class SurgeUpdate(BaseModel):
    zone_id: str
    multiplier: float
    timestamp: datetime = Field(default_factory=datetime.utcnow)


class NotificationTask(BaseModel):
    trip_id: str
    rider_id: str
    driver_id: Optional[str] = None
    channel: Literal["push", "sms"]
    message: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)
