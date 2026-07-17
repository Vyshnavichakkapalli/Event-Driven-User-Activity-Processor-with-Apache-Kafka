from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any

import psycopg2
from psycopg2.extras import RealDictCursor


@dataclass
class AggregateUpdateResult:
    was_processed: bool
    unique_users_count: int | None
    event_type_count: int | None
    top_5_event_types: list[dict[str, Any]]


class DBManager:
    def __init__(self, dsn: str):
        self._dsn = dsn

    def _get_conn(self):
        return psycopg2.connect(self._dsn)

    def health_check(self) -> bool:
        try:
            with self._get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    _ = cur.fetchone()
            return True
        except Exception:
            return False

    def process_event_aggregate(
        self,
        event_id: str,
        user_id: str,
        event_type: str,
        report_date: date,
    ) -> AggregateUpdateResult:
        with self._get_conn() as conn:
            conn.autocommit = False
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    INSERT INTO processed_events (event_id)
                    VALUES (%s)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    (event_id,),
                )
                processed_row = cur.fetchone()

                if not processed_row:
                    return AggregateUpdateResult(
                        was_processed=False,
                        unique_users_count=None,
                        event_type_count=None,
                        top_5_event_types=[],
                    )

                cur.execute(
                    """
                    INSERT INTO daily_user_seen (report_date, user_id)
                    VALUES (%s, %s)
                    ON CONFLICT (report_date, user_id) DO NOTHING
                    RETURNING user_id
                    """,
                    (report_date, user_id),
                )
                seen_row = cur.fetchone()

                if seen_row:
                    cur.execute(
                        """
                        INSERT INTO daily_unique_users (report_date, unique_users_count)
                        VALUES (%s, 1)
                        ON CONFLICT (report_date)
                        DO UPDATE SET unique_users_count = daily_unique_users.unique_users_count + 1
                        """,
                        (report_date,),
                    )

                cur.execute(
                    """
                    INSERT INTO daily_event_type_counts (report_date, event_type, event_count)
                    VALUES (%s, %s, 1)
                    ON CONFLICT (report_date, event_type)
                    DO UPDATE SET event_count = daily_event_type_counts.event_count + 1
                    """,
                    (report_date, event_type),
                )

                cur.execute(
                    "SELECT unique_users_count FROM daily_unique_users WHERE report_date = %s",
                    (report_date,),
                )
                unique_users_count = cur.fetchone()["unique_users_count"]

                cur.execute(
                    """
                    SELECT event_count FROM daily_event_type_counts
                    WHERE report_date = %s AND event_type = %s
                    """,
                    (report_date, event_type),
                )
                event_type_count = cur.fetchone()["event_count"]

                cur.execute(
                    """
                    SELECT event_type, event_count
                    FROM daily_event_type_counts
                    WHERE report_date = %s
                    ORDER BY event_count DESC, event_type ASC
                    LIMIT 5
                    """,
                    (report_date,),
                )
                top_5_event_types = [dict(row) for row in cur.fetchall()]

            conn.commit()

        return AggregateUpdateResult(
            was_processed=True,
            unique_users_count=unique_users_count,
            event_type_count=event_type_count,
            top_5_event_types=top_5_event_types,
        )

    def get_unique_users_count(self, report_date: date) -> int:
        with self._get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT unique_users_count FROM daily_unique_users WHERE report_date = %s",
                    (report_date,),
                )
                row = cur.fetchone()
                return row[0] if row else 0

    def get_event_type_count(self, report_date: date, event_type: str) -> int:
        with self._get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT event_count FROM daily_event_type_counts
                    WHERE report_date = %s AND event_type = %s
                    """,
                    (report_date, event_type),
                )
                row = cur.fetchone()
                return row[0] if row else 0

    def check_processed_event(self, event_id: str) -> bool:
        with self._get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM processed_events WHERE event_id = %s", (event_id,))
                return cur.fetchone() is not None
