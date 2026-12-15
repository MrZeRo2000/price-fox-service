import argparse
import contextlib
import json
import sys
import time
from datetime import datetime
from pathlib import Path

from logger import configure_logging, logger
from cfg import CatalogConfig
from config.settings import resolve_configuration_settings
from repositories import ScrapeStatsRepository, persist_latest_scrape_results
from scraper import run_pipeline
from turso_sync import (
    TursoReplicaConnection,
    is_transient_stream_error,
    load_turso_sync_configuration,
)
from version import APP_VERSION

PERSIST_MAX_ATTEMPTS = 3
PERSIST_RETRY_DELAY_SECONDS = 5


class _NoOpReplica:
    connection = None


def _log_resolved_configuration(
    catalog_config: CatalogConfig,
    args: argparse.Namespace,
    turso_enabled: bool,
) -> None:
    catalog_source = (
        "json_file"
        if catalog_config.product_catalog_path is not None
        else "sqlite_database"
    )

    resolved_configuration = {
        "paths": {
            "data_path": catalog_config.data_path,
            "product_catalog_path": catalog_config.product_catalog_path,
            "product_catalog_db_path": catalog_config.product_catalog_db_path,
        },
        "runtime": {
            "parse_only": args.parse_only,
            "collect_only": args.collect_only,
            "print_json": args.print_json,
            "once_per_day": args.once_per_day,
            "turso_enabled": turso_enabled,
            "catalog_source": catalog_source,
        },
    }
    logger.info("Resolved configuration:")
    logger.info(json.dumps(resolved_configuration, indent=2, ensure_ascii=False))


def _persist_with_retry(product_catalog_replica, catalog_config: CatalogConfig) -> dict:
    """Persist the latest session in its own short replica session, retrying
    when Turso drops the write stream mid-transaction.

    Each attempt re-enters the replica context, i.e. a fresh connection and a
    fresh sync, so a retry never reuses a dead Hrana stream. The persist step
    is idempotent (delete-then-insert for the session, full refresh of the
    derived tables), and a failed attempt is rolled back on exit, so re-running
    it cannot duplicate or half-apply data.
    """
    for attempt in range(1, PERSIST_MAX_ATTEMPTS + 1):
        started = time.monotonic()
        try:
            with product_catalog_replica as replica:
                collect_results = persist_latest_scrape_results(
                    catalog_config, replica.connection
                )
            logger.info(
                f"Persisted scrape results in {time.monotonic() - started:.1f}s "
                f"(attempt {attempt}/{PERSIST_MAX_ATTEMPTS})."
            )
            return collect_results
        except Exception as exc:
            if attempt == PERSIST_MAX_ATTEMPTS or not is_transient_stream_error(exc):
                raise
            delay_seconds = PERSIST_RETRY_DELAY_SECONDS * attempt
            logger.warning(
                f"Turso dropped the write session after {time.monotonic() - started:.1f}s "
                f"(attempt {attempt}/{PERSIST_MAX_ATTEMPTS}): {exc}. "
                f"Retrying in {delay_seconds}s with a fresh connection."
            )
            time.sleep(delay_seconds)
    raise AssertionError("unreachable")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the price fox scraping pipeline (fetch + parse)."
    )
    parser.add_argument(
        "--data-path",
        default=None,
        help="Path to data directory. Defaults to config.settings value.",
    )
    parser.add_argument(
        "--config-path",
        default=None,
        help="Path to product catalog JSON (testing only). Overrides DB loading.",
    )
    parser.add_argument(
        "--db-path",
        default=None,
        help="Path to product catalog SQLite DB. Defaults to config.settings value.",
    )
    parser.add_argument(
        "--print-json",
        action="store_true",
        help="Print full scraper output JSON at the end.",
    )
    parser.add_argument(
        "--parse-only",
        action="store_true",
        help="Skip fetching and parse only the latest fetched session folder.",
    )
    parser.add_argument(
        "--collect-only",
        action="store_true",
        help="Skip fetch/parse and persist latest scrape session into scrape_detailed table.",
    )
    parser.add_argument(
        "--sync",
        action="store_true",
        help=(
            "Require Turso to be fully configured (enabled/url/auth_token in turso.json); "
            "fail instead of silently running against the local DB only."
        ),
    )
    parser.add_argument(
        "--once-per-day",
        action="store_true",
        help=(
            "After syncing with Turso, exit early if scrape_detailed already has rows for "
            "today's session_date."
        ),
    )
    return parser


def main() -> int:
    session_start_datetime = datetime.now()
    parser = _build_parser()
    args = parser.parse_args()
    if args.parse_only and args.collect_only:
        parser.error("--parse-only and --collect-only cannot be used together.")

    resolved_settings = resolve_configuration_settings(
        data_path=args.data_path,
        config_path=args.config_path,
        db_path=args.db_path,
    )
    configure_logging(data_path=resolved_settings.data_path)
    logger.info(f"Price Fox version: {APP_VERSION}")

    turso_config = load_turso_sync_configuration()
    use_sqlite_catalog = args.config_path is None

    if args.sync and use_sqlite_catalog and not turso_config.is_ready:
        logger.error(
            f"--sync was passed but Turso is not fully configured in '{turso_config.config_path}'."
        )
        return 1

    # One reusable handle to the product catalog DB. It is entered twice on
    # purpose -- once before the run and once after -- because holding a Turso
    # embedded-replica connection open across the whole fetch/parse phase lets
    # its Hrana stream expire ("stream not found"). Each `with` re-opens and
    # re-syncs; `TursoReplicaConnection` and `nullcontext` are both reusable.
    product_catalog_replica = (
        TursoReplicaConnection(
            resolved_settings.product_catalog_db_path, turso_config
        )
        if use_sqlite_catalog
        else contextlib.nullcontext(_NoOpReplica())
    )

    try:
        with product_catalog_replica as replica:
            if args.once_per_day:
                if replica.connection is None:
                    logger.info(
                        "--once_per_day check skipped: no SQLite product catalog DB available."
                    )
                else:
                    today_session_date = int(session_start_datetime.strftime("%Y%m%d"))
                    scrape_stats_repository = ScrapeStatsRepository(replica.connection)
                    if scrape_stats_repository.has_rows_for_session_date(today_session_date):
                        logger.info(
                            f"--once_per_day: scrape_stats already has rows for "
                            f"session_date={today_session_date}; skipping run."
                        )
                        return 0

        catalog_config = CatalogConfig(
            data_path=args.data_path,
            config_path=args.config_path,
            db_path=args.db_path,
        )
        _log_resolved_configuration(
            catalog_config,
            args,
            turso_enabled=use_sqlite_catalog and turso_config.enabled,
        )

        result: dict = (
            {"fetch_results": [], "parse_results": []}
            if args.collect_only
            else run_pipeline(catalog_config, parse_only=args.parse_only)
        )

        fetch_results = result.get("fetch_results", [])
        parse_results = result.get("parse_results", [])
        successful_parses = sum(1 for item in parse_results if item.get("status") == "success")

        if args.collect_only:
            logger.info("Collect-only run completed.")
        elif args.parse_only:
            logger.info("Parse-only run completed.")
        else:
            logger.info("Scraper run completed.")
        logger.info(f"Fetched records: {len(fetch_results)}")
        logger.info(f"Parsed records: {len(parse_results)}")
        logger.info(f"Successful parses: {successful_parses}")

        result["collect_results"] = _persist_with_retry(
            product_catalog_replica, catalog_config
        )
    except Exception as exc:
        logger.error(f"Scraper failed: {exc}")
        return 1

    session_root = None
    if fetch_results:
        first_html = fetch_results[0].get("result", {}).get("html")
        if first_html:
            session_root = Path(first_html).parents[2]
    if session_root is not None:
        logger.info(f"Session output folder: {session_root}")

    if args.print_json:
        logger.info(json.dumps(result, indent=2, ensure_ascii=False))

    session_end_datetime = datetime.now()
    session_duration_seconds = int(
        (session_end_datetime - session_start_datetime).total_seconds()
    )
    duration_minutes = session_duration_seconds // 60
    duration_seconds = session_duration_seconds % 60
    logger.info(f"Session start time: {session_start_datetime.isoformat(timespec='seconds')}")
    logger.info(f"Session end time: {session_end_datetime.isoformat(timespec='seconds')}")
    logger.info(f"Session duration: {duration_minutes}m {duration_seconds}s")

    return 0


if __name__ == "__main__":
    sys.exit(main())
