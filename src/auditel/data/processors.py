"""Data processors for converting CSV rows to Couchbase documents."""

import logging
from datetime import datetime
from typing import Any, Dict, List, Tuple

from ..database.operations import DocumentOperations
from .models import (
    Channel,
    Program,
    User,
    UserFamily,
    UserPreference,
)


class ProgramProcessor:
    """Processes program CSV data."""

    def __init__(self):
        """Initialize program processor."""
        self.logger = logging.getLogger(__name__)

    def process_row(self, row: Dict[str, Any]) -> Tuple[str, Dict[str, Any]]:
        """
        Process a single program row.

        Args:
            row: CSV row data

        Returns:
            Tuple of (document_key, document_dict)
        """
        program = Program(
            pid=int(row["pid"]), genre=row["genre"], subgenre=row["subgenre"]
        )
        return program.get_key(), program.to_dict()


class ChannelProcessor:
    """Processes channel CSV data."""

    def __init__(self):
        """Initialize channel processor."""
        self.logger = logging.getLogger(__name__)

    def process_row(self, row: Dict[str, Any]) -> Tuple[str, Dict[str, Any]]:
        """
        Process a single channel row.

        Args:
            row: CSV row data

        Returns:
            Tuple of (document_key, document_dict)
        """
        channel = Channel(id=int(row["id"]), title=row["title"], lag=int(row["lag"]))
        return channel.get_key(), channel.to_dict()


class UserProcessor:
    """Processes user CSV data with preferences."""

    def __init__(self, preferences_file: str):
        """
        Initialize user processor.

        Args:
            preferences_file: Path to user preferences CSV file
        """
        self.logger = logging.getLogger(__name__)
        self.preferences = self._load_preferences(preferences_file)
        self.logger.info(f"📊 Loaded preferences for {len(self.preferences):,} users")

    def _load_preferences(self, file_path: str) -> Dict[int, List[UserPreference]]:
        """
        Load user preferences from CSV file.

        Args:
            file_path: Path to preferences CSV file

        Returns:
            Dictionary mapping user_id to list of preferences
        """
        preferences = {}

        with open(file_path, newline="", encoding="utf-8") as f:
            import csv

            reader = csv.DictReader(f, delimiter=";")

            for row in reader:
                user_id = int(row["user"])
                preference = UserPreference(
                    seconds=int(row["seconds"]), preference=float(row["preference"])
                )
                preferences.setdefault(user_id, []).append(preference)

        return preferences

    def process_row(self, row: Dict[str, Any]) -> Tuple[str, Dict[str, Any]]:
        """
        Process a single user row.

        Args:
            row: CSV row data

        Returns:
            Tuple of (document_key, document_dict)
        """
        user_id = int(row["user_id"])

        family = UserFamily(
            family_id=int(row["family_id"]),
            fam_socio_economic_class=int(row["fam_socio_economic_class"]),
            fam_city_size=int(row["fam_city_size"] or -1),
        )

        user = User(
            user_id=user_id,
            is_subscriber=row["is_subscriber"].lower() == "t",
            gender=row["gender"],
            year_of_birth=int(row["year_of_birth"]),
            age=int(row["age"]),
            age_class=int(row["age_class"]),
            occupation=int(row["occupation"] or -1),  # this can be empty
            cultural_background=int(
                row["cultural_background"] or -1  # this can be empty
            ),
            family=family,
            preferences=self.preferences.get(user_id, []),
        )

        return user.get_key(), user.to_dict()


class ViewingLogProcessor:
    """Processes viewing log CSV data with denormalization."""

    def __init__(self, connection_manager):
        """
        Initialize viewing log processor.

        Args:
            connection_manager: Database connection manager
        """
        self.logger = logging.getLogger(__name__)

        # Create synchronous collections for lookups
        sync_cluster = connection_manager.sync_cluster
        self.programs_coll = sync_cluster.bucket("programs").default_collection()
        self.channels_coll = sync_cluster.bucket("channels").default_collection()
        self.users_coll = sync_cluster.bucket("users").default_collection()

        # Document operations helper
        self.doc_ops = DocumentOperations()

        # Caches for frequently accessed documents
        self.program_cache = {}
        self.channel_cache = {}
        self.user_cache = {}

    def _get_program(self, pid: int) -> Dict[str, Any]:
        """Get program with caching."""
        if pid in self.program_cache:
            return self.program_cache[pid]

        program = self.doc_ops.get_document(self.programs_coll, f"program::{pid}")

        if program is None:
            self.logger.warning(f"Program not found: {pid}")
            program = {
                "pid": pid,
                "genre": "unknown",
                "subgenre": "unknown",
                "title": "unknown",
            }
        self.program_cache[pid] = program
        return program

    def _get_channel(self, channel_id: int) -> Dict[str, Any]:
        """Get channel with caching."""
        if channel_id in self.channel_cache:
            return self.channel_cache[channel_id]

        channel = self.doc_ops.get_document(
            self.channels_coll, f"channel::{channel_id}"
        )

        if channel is None:
            self.logger.warning(f"Channel not found: {channel_id}")
            channel = {"id": channel_id, "title": "unknown", "lag": 0}
        self.channel_cache[channel_id] = channel
        return channel

    def _get_user(self, user_id: int) -> Dict[str, Any]:
        """Get user with caching."""
        if user_id in self.user_cache:
            return self.user_cache[user_id]

        user = self.doc_ops.get_document(self.users_coll, f"user::{user_id}")

        if user is None:
            self.logger.warning(f"User not found: {user_id}")
            user = {
                "user_id": user_id,
                "is_subscriber": False,
                "gender": "unknown",
                "age_class": 0,
            }
            self.user_cache[user_id] = user
        return user

    def process_row(self, row: Dict[str, Any]) -> Tuple[str, Dict[str, Any]]:
        """
        Process a single viewing log row.

        Args:
            row: CSV row data

        Returns:
            Tuple of (document_key, document_dict)

        Raises:
            ValueError: If row data is invalid
        """
        try:
            # Parse numeric values
            pid = int(row["program_id"])
            channel_id = int(row["epg_channel_id"])
            user_id = int(row["user"])
            group_id = int(row["group_id"])
            log_id = int(row["id"])

            # Parse datetime values
            starttime = datetime.fromisoformat(row["starttime"])
            endtime = datetime.fromisoformat(row["endtime"])
            duration = int((endtime - starttime).total_seconds())

        except (ValueError, KeyError) as e:
            raise ValueError(f"Invalid data in viewing log row: {e}")

        # Get denormalized data
        program_data = self._get_program(pid)
        channel_data = self._get_channel(channel_id)
        user_data = self._get_user(user_id)

        # Create viewing log document
        doc = {
            "type": "viewing_log",
            "id": log_id,
            "starttime": row["starttime"],
            "endtime": row["endtime"],
            "time_slot": row["time_slot"],
            "day_of_week": row["day_of_week"],
            "duration_seconds": duration,
            "program": program_data,
            "channel": channel_data,
            "user": {
                "user_id": user_data["user_id"],
                "is_subscriber": user_data["is_subscriber"],
                "gender": user_data["gender"],
                "age_class": user_data["age_class"],
            },
            "group_id": group_id,
        }

        # Generate key
        date_part = starttime.strftime("%Y-%m-%d")
        key = f"vlog::{date_part}::{pid}::{group_id}::{log_id}"

        return key, doc
