from __future__ import annotations

import hashlib
import json
import random
import re
import sqlite3
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import urlparse

IP_ADDRESS_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")


def proxy_id(proxy_url: str) -> str:
    parsed = urlparse(proxy_url)
    identity = parsed.netloc or proxy_url
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()[:12]


def _safe_reason(reason: str) -> str:
    return IP_ADDRESS_RE.sub("<ip>", reason).replace("\n", " ")[:200]


class ProxyMetricsStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 30000")
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self.connection() as conn:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS proxy_nodes (
                    provider TEXT NOT NULL,
                    proxy_id TEXT NOT NULL,
                    first_seen_at TEXT NOT NULL,
                    last_seen_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL,
                    benched_until TEXT,
                    acquire_count INTEGER NOT NULL DEFAULT 0,
                    success_count INTEGER NOT NULL DEFAULT 0,
                    failure_count INTEGER NOT NULL DEFAULT 0,
                    last_acquired_at TEXT,
                    last_success_at TEXT,
                    last_failure_at TEXT,
                    last_failure_reason TEXT,
                    PRIMARY KEY (provider, proxy_id)
                );

                CREATE TABLE IF NOT EXISTS proxy_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    occurred_at TEXT NOT NULL,
                    provider TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    proxy_id TEXT,
                    count INTEGER NOT NULL DEFAULT 1,
                    detail_json TEXT NOT NULL DEFAULT '{}'
                );

                CREATE INDEX IF NOT EXISTS idx_proxy_events_provider_time
                    ON proxy_events (provider, occurred_at);

                CREATE TABLE IF NOT EXISTS proxy_auth_recovery (
                    provider TEXT PRIMARY KEY,
                    opened_at TEXT NOT NULL,
                    attempts INTEGER NOT NULL,
                    next_probe_at TEXT NOT NULL,
                    last_outcome TEXT NOT NULL
                );
                """
            )
            event_columns = {
                str(row["name"])
                for row in conn.execute("PRAGMA table_info(proxy_events)").fetchall()
            }
            if "source" not in event_columns:
                try:
                    conn.execute("ALTER TABLE proxy_events ADD COLUMN source TEXT")
                except sqlite3.OperationalError as exc:
                    if "duplicate column name" not in str(exc).lower():
                        raise
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_proxy_events_provider_source_time
                ON proxy_events (provider, source, occurred_at)
                """
            )

    def reserve_auth_probe(
        self, provider: str, opened_at: datetime, *, now: datetime | None = None,
    ) -> int | None:
        now = now or datetime.now(UTC)
        if now < opened_at + timedelta(minutes=5):
            return None
        with self.connection() as conn:
            # The durable claim serializes source workers, pool instances and
            # restarts. Reserve the next slot before any extraction/network I/O.
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM proxy_auth_recovery WHERE provider=?", (provider,),
            ).fetchone()
            same_incident = row is not None and row["opened_at"] == opened_at.isoformat()
            if same_incident and datetime.fromisoformat(row["next_probe_at"]) > now:
                return None
            attempt = row["attempts"] + 1 if same_incident else 1
            seconds = min(300 * 2 ** min(attempt, 4), 3600) + random.uniform(0, 30)
            next_at = now + timedelta(seconds=seconds)
            conn.execute(
                "INSERT INTO proxy_auth_recovery VALUES (?,?,?,?,?) "
                "ON CONFLICT(provider) DO UPDATE SET opened_at=excluded.opened_at, "
                "attempts=excluded.attempts, next_probe_at=excluded.next_probe_at, "
                "last_outcome=excluded.last_outcome",
                (provider, opened_at.isoformat(), attempt, next_at.isoformat(), "in_flight"),
            )
            return attempt

    def record_auth_probe(
        self, provider: str, opened_at: datetime, attempt: int, outcome: str,
        *, proxy_url: str | None = None,
    ) -> None:
        if outcome not in {"success", "auth_407", "transport_error", "http_error",
                           "extraction_error", "budget_exhausted", "marker_changed"}:
            raise ValueError("Invalid authentication probe outcome")
        with self.connection() as conn:
            conn.execute(
                "UPDATE proxy_auth_recovery SET last_outcome=? "
                "WHERE provider=? AND opened_at=? AND attempts=?",
                (outcome, provider, opened_at.isoformat(), attempt),
            )
            # A neutral connectivity probe is not a successful crawl and must
            # not reset the paid no-success extraction budget.
            self._insert_event(
                conn, provider=provider, event_type="auth_probe_" + outcome,
                occurred_at=datetime.now(UTC).isoformat(), source="auth_probe",
                proxy_identifier=proxy_id(proxy_url) if proxy_url else None,
                detail={"attempt": attempt},
            )

    @staticmethod
    def _unconfirmed(conn: sqlite3.Connection, provider: str) -> sqlite3.Row:
        return conn.execute(
            """
            SELECT COALESCE(SUM(count), 0) AS total, MAX(occurred_at) AS latest
            FROM proxy_events
            WHERE provider = ? AND event_type = 'extraction_reserved'
              AND id > (SELECT COALESCE(MAX(id), 0) FROM proxy_events
                        WHERE provider = ? AND event_type = 'request_success')
            """, (provider, provider),
        ).fetchone()

    def needs_paid_validation(self, provider: str, limit: int) -> bool:
        with self.connection() as conn:
            return self._unconfirmed(conn, provider)["total"] >= limit

    def reserve_extraction(
        self,
        provider: str,
        count: int,
        *,
        max_per_hour: int,
        max_per_day: int,
        max_without_success: int,
        source: str | None = None,
        allow_recovery: bool = False,
        allocation: str = "configured",
    ) -> int:
        if count < 1 or min(max_per_hour, max_per_day, max_without_success) < 1:
            raise ValueError("Paid proxy extraction limits must be positive")
        now = datetime.now(UTC)
        with self.connection() as conn:
            # Reserve before the API call, atomically across pools and restarts.
            conn.execute("BEGIN IMMEDIATE")
            usage = conn.execute(
                """
                SELECT COALESCE(SUM(count), 0) AS daily,
                    COALESCE(SUM(CASE WHEN occurred_at > ? THEN count ELSE 0 END), 0) AS hourly
                FROM proxy_events
                WHERE provider = ? AND event_type = 'extraction_reserved'
                    AND occurred_at > ?
                """,
                ((now - timedelta(hours=1)).isoformat(), provider,
                 (now - timedelta(days=1)).isoformat()),
            ).fetchone()
            # Protect the last 10% of either rolling window for empty pools.
            # Decide under the same write lock as the actual reservation.
            if allocation in {"pressure", "recovery"} and any(
                (usage[window] + count) * 10 > limit * 9
                for window, limit in (("hourly", max_per_hour), ("daily", max_per_day))
            ):
                if allocation == "pressure":
                    return 0  # Optional; keep using the cached route.
                count = 1
            pending = self._unconfirmed(conn, provider)
            recovery = pending["total"] >= max_without_success
            if allow_recovery and recovery:
                # The reservation itself persists the cooldown even on timeout
                # or process death. A new 407 marker cannot restart the clock.
                if datetime.fromisoformat(pending["latest"]) > now - timedelta(hours=6):
                    raise RuntimeError("Paid proxy no-success extraction budget exhausted")
                count = 1
            elif pending["total"] + count > max_without_success:
                if not allow_recovery:
                    raise RuntimeError("Paid proxy no-success extraction budget exhausted")
                count = max_without_success - pending["total"]
            if usage["hourly"] + count > max_per_hour:
                raise RuntimeError("Paid proxy hourly extraction budget exhausted")
            if usage["daily"] + count > max_per_day:
                raise RuntimeError("Paid proxy daily extraction budget exhausted")
            self._insert_event(
                conn, provider=provider, event_type="extraction_reserved",
                occurred_at=now.isoformat(), count=count, source=source,
                detail={"recovery": True} if recovery else {},
            )
            return count

    def record_batch(
        self,
        provider: str,
        proxy_urls: list[str],
        *,
        expires_at: datetime | None = None,
        expires_at_by_proxy: dict[str, datetime] | None = None,
        source: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        now = datetime.now(UTC).isoformat()
        identifiers = list(dict.fromkeys(proxy_id(url) for url in proxy_urls))
        expiry_by_identifier = {
            proxy_id(url): (
                expires_at_by_proxy[url]
                if expires_at_by_proxy is not None and url in expires_at_by_proxy
                else expires_at
            )
            for url in proxy_urls
        }
        if any(value is None for value in expiry_by_identifier.values()):
            raise ValueError("record_batch requires an expiry for every proxy")
        with self.connection() as conn:
            existing = {
                row["proxy_id"]
                for row in conn.execute(
                    "SELECT proxy_id FROM proxy_nodes WHERE provider = ?",
                    (provider,),
                )
            }
            for identifier in identifiers:
                expiry = expiry_by_identifier[identifier]
                assert expiry is not None
                conn.execute(
                    """
                    INSERT INTO proxy_nodes (
                        provider, proxy_id, first_seen_at, last_seen_at, expires_at
                    ) VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(provider, proxy_id) DO UPDATE SET
                        last_seen_at = excluded.last_seen_at,
                        expires_at = excluded.expires_at
                    """,
                    (provider, identifier, now, now, expiry.isoformat()),
                )
            event_detail = {
                "returned": len(identifiers),
                "new": sum(identifier not in existing for identifier in identifiers),
            }
            event_detail.update(detail or {})
            self._insert_event(
                conn,
                provider=provider,
                event_type="batch_fetched",
                occurred_at=now,
                count=len(identifiers),
                source=source,
                detail=event_detail,
            )

    def record_acquire(
        self, provider: str, proxy_url: str, *, source: str | None = None,
        wait_ms: int | None = None,
    ) -> None:
        now = datetime.now(UTC).isoformat()
        identifier = proxy_id(proxy_url)
        with self.connection() as conn:
            conn.execute(
                """
                UPDATE proxy_nodes
                SET acquire_count = acquire_count + 1, last_acquired_at = ?
                WHERE provider = ? AND proxy_id = ?
                """,
                (now, provider, identifier),
            )
            self._insert_event(
                conn,
                provider=provider,
                event_type="lease_acquired",
                occurred_at=now,
                proxy_identifier=identifier,
                source=source,
                detail={"wait_ms": max(0, wait_ms)} if wait_ms is not None else None,
            )

    def record_success(
        self, provider: str, proxy_url: str, *, source: str | None = None
    ) -> None:
        now = datetime.now(UTC).isoformat()
        identifier = proxy_id(proxy_url)
        with self.connection() as conn:
            conn.execute(
                """
                UPDATE proxy_nodes
                SET success_count = success_count + 1, last_success_at = ?
                WHERE provider = ? AND proxy_id = ?
                """,
                (now, provider, identifier),
            )
            self._insert_event(
                conn,
                provider=provider,
                event_type="request_success",
                occurred_at=now,
                proxy_identifier=identifier,
                source=source,
            )

    def record_failure(
        self,
        provider: str,
        proxy_url: str,
        *,
        reason: str,
        benched_until: datetime | None,
        source: str | None = None,
    ) -> None:
        now = datetime.now(UTC).isoformat()
        identifier = proxy_id(proxy_url)
        safe_reason = _safe_reason(reason)
        with self.connection() as conn:
            conn.execute(
                """
                UPDATE proxy_nodes
                SET failure_count = failure_count + 1,
                    last_failure_at = ?,
                    last_failure_reason = ?,
                    benched_until = CASE
                        WHEN ? IS NULL THEN benched_until
                        ELSE ?
                    END
                WHERE provider = ? AND proxy_id = ?
                """,
                (
                    now,
                    safe_reason,
                    benched_until.isoformat() if benched_until else None,
                    benched_until.isoformat() if benched_until else None,
                    provider,
                    identifier,
                ),
            )
            self._insert_event(
                conn,
                provider=provider,
                event_type="proxy_benched" if benched_until else "request_failure",
                occurred_at=now,
                proxy_identifier=identifier,
                source=source,
                detail={"reason": safe_reason, "benched": benched_until is not None},
            )

    def record_api_error(
        self, provider: str, reason: str, *, source: str | None = None
    ) -> None:
        with self.connection() as conn:
            self._insert_event(
                conn,
                provider=provider,
                event_type="api_error",
                occurred_at=datetime.now(UTC).isoformat(),
                source=source,
                detail={"reason": _safe_reason(reason)},
            )

    def record_pool_empty(self, provider: str, *, source: str | None = None) -> None:
        with self.connection() as conn:
            self._insert_event(
                conn,
                provider=provider,
                event_type="pool_empty",
                occurred_at=datetime.now(UTC).isoformat(),
                source=source,
            )

    @staticmethod
    def _insert_event(
        conn: sqlite3.Connection,
        *,
        provider: str,
        event_type: str,
        occurred_at: str,
        proxy_identifier: str | None = None,
        count: int = 1,
        source: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> None:
        conn.execute(
            """
            INSERT INTO proxy_events (
                occurred_at, provider, event_type, proxy_id, count, source, detail_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                occurred_at,
                provider,
                event_type,
                proxy_identifier,
                count,
                source,
                json.dumps(detail or {}, ensure_ascii=True),
            ),
        )

    def snapshot(
        self,
        *,
        provider: str,
        since: datetime,
        now: datetime,
        event_limit: int = 50,
    ) -> dict[str, Any]:
        since_iso = since.isoformat()
        now_iso = now.isoformat()
        with self.connection() as conn:
            node_rows = conn.execute(
                """
                SELECT * FROM proxy_nodes
                WHERE provider = ?
                  AND (
                      expires_at > ?
                      OR COALESCE(last_acquired_at, last_seen_at) >= ?
                  )
                ORDER BY COALESCE(last_acquired_at, last_seen_at) DESC
                """,
                (provider, now_iso, since_iso),
            ).fetchall()
            event_rows = conn.execute(
                """
                SELECT occurred_at, event_type, proxy_id, count, source, detail_json
                FROM proxy_events
                WHERE provider = ? AND occurred_at >= ?
                ORDER BY id DESC
                LIMIT ?
                """,
                (provider, since_iso, event_limit),
            ).fetchall()
            aggregate_rows = conn.execute(
                """
                SELECT
                    event_type,
                    COUNT(*) AS events,
                    SUM(count) AS count,
                    MAX(occurred_at) AS last_at
                FROM proxy_events
                WHERE provider = ? AND occurred_at >= ?
                GROUP BY event_type
                """,
                (provider, since_iso),
            ).fetchall()
            source_aggregate_rows = conn.execute(
                """
                SELECT
                    COALESCE(source, 'unknown') AS source,
                    event_type,
                    SUM(count) AS count,
                    MAX(occurred_at) AS last_at
                FROM proxy_events
                WHERE provider = ? AND occurred_at >= ?
                GROUP BY COALESCE(source, 'unknown'), event_type
                ORDER BY source, event_type
                """,
                (provider, since_iso),
            ).fetchall()
            trend_rows = conn.execute(
                """
                SELECT
                    substr(occurred_at, 1, 13) AS hour,
                    event_type,
                    SUM(count) AS count
                FROM proxy_events
                WHERE provider = ? AND occurred_at >= ?
                GROUP BY hour, event_type
                ORDER BY hour
                """,
                (provider, since_iso),
            ).fetchall()

        aggregates = {
            row["event_type"]: {
                "count": int(row["count"] or 0),
                "events": int(row["events"] or 0),
                "last_at": row["last_at"],
            }
            for row in aggregate_rows
        }
        nodes = []
        active_nodes = 0
        benched_nodes = 0
        expired_nodes = 0
        for row in node_rows:
            if row["expires_at"] <= now_iso:
                status = "expired"
                expired_nodes += 1
            elif row["benched_until"] and row["benched_until"] > now_iso:
                status = "benched"
                benched_nodes += 1
            else:
                status = "active"
                active_nodes += 1
            attempts = int(row["success_count"]) + int(row["failure_count"])
            if status != "expired":
                nodes.append(
                    {
                        **dict(row),
                        "status": status,
                        "success_rate": (
                            int(row["success_count"]) / attempts if attempts else None
                        ),
                    }
                )

        trend: dict[str, dict[str, Any]] = {}
        for row in trend_rows:
            bucket = trend.setdefault(
                row["hour"],
                {
                    "hour": f"{row['hour']}:00:00+00:00",
                    "extracted": 0,
                    "leases": 0,
                    "successes": 0,
                    "failures": 0,
                    "api_errors": 0,
                },
            )
            field = {
                "batch_fetched": "extracted",
                "lease_acquired": "leases",
                "request_success": "successes",
                "proxy_benched": "failures",
                "request_failure": "failures",
                "api_error": "api_errors",
            }.get(row["event_type"])
            if field:
                bucket[field] += int(row["count"] or 0)

        successes = aggregates.get("request_success", {}).get("count", 0)
        failures = sum(
            aggregates.get(event_type, {}).get("count", 0)
            for event_type in ("proxy_benched", "request_failure")
        )
        attempts = successes + failures
        extracted = aggregates.get("batch_fetched", {}).get("count", 0)
        source_summaries: dict[str, dict[str, Any]] = {}
        for row in source_aggregate_rows:
            source = str(row["source"])
            summary = source_summaries.setdefault(
                source,
                {
                    "source": source,
                    "extracted": 0,
                    "leases": 0,
                    "successes": 0,
                    "failures": 0,
                    "api_errors": 0,
                    "pool_empty_events": 0,
                    "success_rate": None,
                    "last_activity_at": None,
                },
            )
            event_type = str(row["event_type"])
            count = int(row["count"] or 0)
            field = {
                "batch_fetched": "extracted",
                "lease_acquired": "leases",
                "request_success": "successes",
                "proxy_benched": "failures",
                "request_failure": "failures",
                "api_error": "api_errors",
                "pool_empty": "pool_empty_events",
            }.get(event_type)
            if field:
                summary[field] += count
            last_at = row["last_at"]
            if (
                last_at
                and (
                    summary["last_activity_at"] is None
                    or last_at > summary["last_activity_at"]
                )
            ):
                summary["last_activity_at"] = last_at
        for summary in source_summaries.values():
            source_attempts = summary["successes"] + summary["failures"]
            summary["success_rate"] = (
                summary["successes"] / source_attempts
                if source_attempts
                else None
            )
        return {
            "provider": provider,
            "generated_at": now,
            "active_nodes": active_nodes,
            "benched_nodes": benched_nodes,
            "expired_nodes": expired_nodes,
            "extracted": extracted,
            "unique_nodes": len(node_rows),
            "leases": aggregates.get("lease_acquired", {}).get("count", 0),
            "successes": successes,
            "failures": failures,
            "api_errors": aggregates.get("api_error", {}).get("count", 0),
            "pool_empty_events": aggregates.get("pool_empty", {}).get("count", 0),
            "batches": aggregates.get("batch_fetched", {}).get("events", 0),
            "success_rate": successes / attempts if attempts else None,
            "requests_per_proxy": attempts / extracted if extracted else None,
            "last_batch_at": aggregates.get("batch_fetched", {}).get("last_at"),
            "last_success_at": aggregates.get("request_success", {}).get("last_at"),
            "last_failure_at": max(
                (
                    aggregates.get(event_type, {}).get("last_at")
                    for event_type in ("proxy_benched", "request_failure")
                    if aggregates.get(event_type, {}).get("last_at")
                ),
                default=None,
            ),
            "sources": list(source_summaries.values()),
            "nodes": nodes,
            "trend": list(trend.values()),
            "events": [
                {
                    "occurred_at": row["occurred_at"],
                    "event_type": row["event_type"],
                    "proxy_id": row["proxy_id"],
                    "count": int(row["count"]),
                    "source": row["source"] or "unknown",
                    "detail": json.loads(row["detail_json"] or "{}"),
                }
                for row in event_rows
            ],
        }
