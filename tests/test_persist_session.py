import contextlib
import sqlite3
from pathlib import Path

import pytest

import main
from processor import (
    ScrapeAnalysisProcessor,
    ScrapeConsolidatedProcessor,
    ScrapeStatsProcessor,
)
from repositories import ScrapeDetailedRepository
from turso_sync import is_transient_stream_error

_DDL_PATH = Path(__file__).resolve().parents[1] / "db" / "ddl.sql"
SESSION_DATE = 20261215

IDLE_ERROR = ValueError(
    'Hrana: `stream error: `Error { message: "SQLite error: interactive transaction was '
    'rolled back because the stream was idle for too long; retry the transaction", '
    'code: "SQLITE_BUSY" }``'
)


@pytest.fixture
def connection(tmp_path: Path):
    conn = sqlite3.connect(tmp_path / "catalog.sqlite", isolation_level=None)
    conn.executescript(_DDL_PATH.read_text(encoding="utf-8"))
    yield conn
    conn.close()


def _rows(count: int, session_date: int = SESSION_DATE):
    # (session_date, product_id, url_id, url, parsed_status, parsed_value, parse_error)
    return [
        (session_date, url_id % 5, url_id, f"https://shop/{url_id}", 1, 100 + url_id, None)
        for url_id in range(count)
    ]


def test_replace_session_rows_inserts_in_chunks_and_replaces(connection, monkeypatch) -> None:
    monkeypatch.setattr(ScrapeDetailedRepository, "INSERT_CHUNK_SIZE", 4)
    repository = ScrapeDetailedRepository(connection)

    repository.replace_session_rows(session_date=SESSION_DATE, rows=_rows(10))
    result = repository.replace_session_rows(session_date=SESSION_DATE, rows=_rows(9))

    assert result["deleted_rows"] == 10
    assert result["saved_rows"] == 9
    stored = connection.execute(
        "SELECT url_id, url, parsed_value FROM scrape_detailed ORDER BY url_id"
    ).fetchall()
    assert stored == [(i, f"https://shop/{i}", 100 + i) for i in range(9)]


def test_replace_session_rows_with_no_rows(connection) -> None:
    result = ScrapeDetailedRepository(connection).replace_session_rows(
        session_date=SESSION_DATE, rows=[]
    )
    assert result["saved_rows"] == 0


def test_processor_saved_rows_match_table_contents(connection) -> None:
    ScrapeDetailedRepository(connection).replace_session_rows(
        session_date=SESSION_DATE, rows=_rows(12)
    )

    consolidated = ScrapeConsolidatedProcessor(connection).replace_for_session(SESSION_DATE)
    analysis = ScrapeAnalysisProcessor(connection).refresh()
    stats = ScrapeStatsProcessor(connection).refresh()

    def count(table: str) -> int:
        return connection.execute(f"SELECT COUNT(1) FROM {table}").fetchone()[0]

    assert consolidated["saved_rows"] == count("scrape_consolidated") == 5
    assert analysis["saved_rows"] == count("scrape_analysis") == 5
    assert stats["saved_rows"] == count("scrape_stats") == 1


@pytest.mark.parametrize(
    "error, expected",
    [
        (IDLE_ERROR, True),
        (
            ValueError(
                'Hrana: `api error: `status=404 Not Found, body={"error":"stream not found: ff5702e0:237cbd6"}``'
            ),
            True,
        ),
        (ValueError("SQLite error: UNIQUE constraint failed"), False),
        (RuntimeError("Table 'scrape_detailed' does not exist"), False),
    ],
)
def test_is_transient_stream_error(error, expected) -> None:
    assert is_transient_stream_error(error) is expected


class _CountingReplica:
    def __init__(self):
        self.enters = 0
        self.exits = []
        self.connection = object()

    def __enter__(self):
        self.enters += 1
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.exits.append(exc_type)
        return False


def test_persist_retries_transient_error_with_fresh_session(monkeypatch) -> None:
    outcomes = [IDLE_ERROR, {"saved_rows": 34}]

    def fake_persist(catalog_config, db_connection):
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(main, "persist_latest_scrape_results", fake_persist)
    monkeypatch.setattr(main.time, "sleep", lambda seconds: None)
    replica = _CountingReplica()

    assert main._persist_with_retry(replica, catalog_config=None) == {"saved_rows": 34}
    assert replica.enters == 2
    assert replica.exits == [ValueError, None]


def test_persist_gives_up_after_max_attempts(monkeypatch) -> None:
    def fake_persist(catalog_config, db_connection):
        raise IDLE_ERROR

    monkeypatch.setattr(main, "persist_latest_scrape_results", fake_persist)
    monkeypatch.setattr(main.time, "sleep", lambda seconds: None)
    replica = _CountingReplica()

    with pytest.raises(ValueError, match="idle for too long"):
        main._persist_with_retry(replica, catalog_config=None)
    assert replica.enters == main.PERSIST_MAX_ATTEMPTS


def test_persist_does_not_retry_other_errors(monkeypatch) -> None:
    def fake_persist(catalog_config, db_connection):
        raise RuntimeError("Table 'scrape_detailed' does not exist")

    monkeypatch.setattr(main, "persist_latest_scrape_results", fake_persist)
    replica = _CountingReplica()

    with pytest.raises(RuntimeError):
        main._persist_with_retry(replica, catalog_config=None)
    assert replica.enters == 1


def test_replica_close_rolls_back_when_body_raised(tmp_path: Path, monkeypatch) -> None:
    import turso_sync

    calls = []

    class FakeConnection:
        def commit(self):
            calls.append("commit")

        def rollback(self):
            calls.append("rollback")

        def close(self):
            calls.append("close")

    monkeypatch.setattr(turso_sync, "flush_sqlite_to_disk", lambda path: None)
    monkeypatch.setattr(turso_sync, "_backup_replica_files", lambda path: None)
    replica = turso_sync.TursoReplicaConnection(str(tmp_path / "db.sqlite"), config=None)
    monkeypatch.setattr(
        replica, "open", lambda: (setattr(replica, "_connection", FakeConnection()), replica)[1]
    )

    with contextlib.suppress(ValueError):
        with replica:
            raise ValueError("boom")
    assert calls == ["rollback", "close"]

    calls.clear()
    with replica:
        pass
    assert calls == ["commit", "close"]
