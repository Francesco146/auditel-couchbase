"""Data models for Auditel entities."""

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List


@dataclass
class UserFamily:
    """User family information."""

    family_id: int
    fam_socio_economic_class: int
    fam_city_size: int


@dataclass
class UserPreference:
    """User preference for content."""

    channel_id: int
    seconds: int
    preference: float


@dataclass
class User:
    """User model with demographics and preferences."""

    user_id: int
    is_subscriber: bool
    gender: str
    year_of_birth: int
    age: int
    age_class: int
    occupation: int
    cultural_background: int
    family: UserFamily
    preferences: List[UserPreference]

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for Couchbase storage."""
        return {
            "type": "user",
            "user_id": self.user_id,
            "is_subscriber": self.is_subscriber,
            "gender": self.gender,
            "year_of_birth": self.year_of_birth,
            "age": self.age,
            "age_class": self.age_class,
            "occupation": self.occupation,
            "cultural_background": self.cultural_background,
            "family": {
                "family_id": self.family.family_id,
                "fam_socio_economic_class": self.family.fam_socio_economic_class,
                "fam_city_size": self.family.fam_city_size,
            },
            "preferences": [
                {"channel_id": p.channel_id, "seconds": p.seconds, "preference": p.preference}
                for p in self.preferences
            ],
        }

    def get_key(self) -> str:
        """Get document key for Couchbase."""
        return f"user::{self.user_id}"


@dataclass
class ViewingGroup:
    """Viewing group information."""

    group_id: int
    group_size: int
    user_ids: List[int]


@dataclass
class ViewingLog:
    """Viewing log model with denormalized data."""

    id: int
    starttime: datetime
    endtime: datetime
    time_slot: str
    day_of_week: str
    duration_seconds: int
    program: Dict[str, Any]
    channel: Dict[str, Any]
    user_id: int
    viewing_group: ViewingGroup

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for Couchbase storage."""
        return {
            "type": "viewing_log",
            "id": self.id,
            "starttime": self.starttime.isoformat(),
            "endtime": self.endtime.isoformat(),
            "time_slot": self.time_slot,
            "day_of_week": self.day_of_week,
            "duration_seconds": self.duration_seconds,
            "program": self.program,
            "channel": self.channel,
            "user_id": self.user_id,
            "viewing_group": {
                "group_id": self.viewing_group.group_id,
                "group_size": self.viewing_group.group_size,
                "user_ids": self.viewing_group.user_ids,
            },
        }

    def get_key(self) -> str:
        """Get document key for Couchbase."""
        date_part = self.starttime.strftime("%Y-%m-%d")
        return f"vlog::{date_part}::{self.program['pid']}::{self.viewing_group.group_id}::{self.id}"
