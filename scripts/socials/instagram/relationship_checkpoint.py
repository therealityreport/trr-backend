"""Keep anonymous list rows and pagination state in one local transaction."""

from __future__ import annotations

import fcntl
import json
import os
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import TypedDict


class RelationshipRow(TypedDict):
    owner_username: str
    username: str
    user_id: str | None
    observed_at: str


@dataclass
class RelationshipProgress:
    profile_id: str | None
    reported_count: int | None = None
    displayed_count: str | None = None
    first_exact_count: int | None = None
    count_changed: bool = False
    observed_at: str | None = None
    rows: list[RelationshipRow] = field(default_factory=list)
    pending_rows: list[RelationshipRow] = field(default_factory=list)
    pages_fetched: int = 0
    next_cursor: str | None = None
    seen_cursors: list[str] = field(default_factory=list)
    pagination_error: str | None = None
    rejected_rows: int = 0


class RelationshipCheckpoint:
    def __init__(self, database: sqlite3.Connection) -> None:
        self.database = database

    def load(self, account: str, direction: str) -> RelationshipProgress | None:
        row = self.database.execute(
            "SELECT state FROM relationship_progress WHERE account = ? AND direction = ?",
            (account, direction),
        ).fetchone()
        if row is None:
            return None
        try:
            return RelationshipProgress(**json.loads(row[0]))
        except (TypeError, ValueError) as exc:
            raise ValueError("The relationship checkpoint contains invalid progress.") from exc

    def save(self, account: str, direction: str, progress: RelationshipProgress) -> None:
        with self.database:
            self.database.execute(
                """INSERT INTO relationship_progress (account, direction, state) VALUES (?, ?, ?)
                ON CONFLICT (account, direction) DO UPDATE SET state = excluded.state""",
                (account, direction, json.dumps(vars(progress), separators=(",", ":"))),
            )


@contextmanager
def open_checkpoint(
    path: Path, *, accounts: list[str], directions: tuple[str, ...], page_size: int
) -> Iterator[RelationshipCheckpoint]:
    scope = json.dumps(
        {"version": 1, "accounts": sorted(accounts), "directions": sorted(directions), "page_size": page_size},
        sort_keys=True,
    )
    path.mkdir(mode=0o700, exist_ok=True)
    # On macOS an exclusive lock on the database itself blocks SQLite's transactions.
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("The relationship checkpoint is already in use.") from exc
        state_path = path / "progress.sqlite3"
        os.close(os.open(state_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600))
        with closing(sqlite3.connect(state_path)) as database:
            if state_path.stat().st_size == 0:
                with database:
                    database.execute("BEGIN")
                    database.execute("CREATE TABLE anonymous_relationship_capture (scope TEXT NOT NULL)")
                    database.execute("INSERT INTO anonymous_relationship_capture VALUES (?)", (scope,))
                    database.execute(
                        """CREATE TABLE relationship_progress (
                            account TEXT NOT NULL,
                            direction TEXT NOT NULL,
                            state TEXT NOT NULL,
                            PRIMARY KEY (account, direction)
                        )"""
                    )
            elif database.execute("SELECT scope FROM anonymous_relationship_capture").fetchone() != (scope,):
                raise ValueError("Checkpoint does not match these accounts, directions, or page size.")
            yield RelationshipCheckpoint(database)
    finally:
        os.close(descriptor)
