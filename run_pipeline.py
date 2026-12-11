"""Single-command orchestrator for the Airbus MediaWiki `action=parse` -> GCP -> Vertex AI Search pipeline.

Runs cleanly in-process (both locally on a corporate laptop and inside a GCP Cloud Run Job):
  Stage 1 (`1_crawl_html.py`) — Fast metadata/redirects + polite concurrent `action=parse` HTML crawl
  Stage 2 (`2_chunk_html.py`) — Stdlib HTML -> clean Markdown chunks with `#section` deep links (Option 2)
  Guard                       — Drop-guard check before any cloud writes
  Stage 3 (`3_deploy_gcp.py`) — GCS upload (`ing-dev`) -> BigQuery Authorized View (`data-dom`) -> Vertex AI Search (`everyday-dev`)
"""

from __future__ import annotations

import argparse
import datetime as dt
import importlib
import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from wiki_utils import (
    add_common_mediawiki_cli_args,
    create_mediawiki_session,
    get_logger,
    maybe_login_mediawiki,
    mw_api_request,
)

_step1 = importlib.import_module("1_crawl_html")
_step2 = importlib.import_module("2_chunk_html")
_step3 = importlib.import_module("3_deploy_gcp")

logger = get_logger("run_pipeline")
ROOT = Path(__file__).resolve().parent
DEFAULT_PARSED_DIR = ROOT / "wikimedia-data" / "parsed_html"


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


def _env_list(name: str, default: List[str]) -> List[str]:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return list(default)
    return [part.strip() for part in raw.replace(",", " ").split() if part.strip()]


def has_mediawiki_changes_since(
    api_url: str,
    since_iso_utc: str,
    bypass_proxy: bool = False,
    cookie_file: Optional[str] = None,
) -> Tuple[bool, str]:
    """Check lightweight MediaWiki `recentchanges` and delete/move `logevents` since `since_iso_utc`."""
    session = create_mediawiki_session(bypass_proxy=bypass_proxy, cookie_file=cookie_file)
    try:
        maybe_login_mediawiki(session, api_url, timeout=30)
        rc_data = mw_api_request(
            session,
            api_url,
            params={
                "action": "query",
                "list": "recentchanges",
                "rcend": since_iso_utc,
                "rclimit": "5",
                "rcprop": "title|timestamp|type",
                "format": "json",
            },
            method="GET",
            timeout=30,
            context="MediaWiki recentchanges check",
        )
        rc_items = rc_data.get("query", {}).get("recentchanges", [])
        if rc_items:
            return True, f"detected {len(rc_items)}+ recent change(s) since {since_iso_utc}"

        for log_type in ("delete", "move"):
            le_data = mw_api_request(
                session,
                api_url,
                params={
                    "action": "query",
                    "list": "logevents",
                    "letype": log_type,
                    "leend": since_iso_utc,
                    "lelimit": "5",
                    "format": "json",
                },
                method="GET",
                timeout=30,
                context=f"MediaWiki {log_type} logevents check",
            )
            le_items = le_data.get("query", {}).get("logevents", [])
            if le_items:
                return True, f"detected {len(le_items)}+ `{log_type}` event(s) since {since_iso_utc}"

        return False, f"0 edits/deletes/moves since {since_iso_utc}"
    finally:
        session.close()


def verify_outputs(
    parsed_dir: Path,
    selected_options: List[str],
    min_page_floor: int = 500,
    is_partial_test: bool = False,
    max_failure_ratio: float = 0.05,
) -> Dict[str, Any]:
    """Validate generated Option 1 HTML manifests and Option 2 BQ chunks before touching GCP."""
    manifest_path = parsed_dir / "pages_manifest.json"
    meta_path = parsed_dir / "metadata.jsonl"
    chunks_path = parsed_dir / "chunks_bq.jsonl"

    if not manifest_path.is_file() or not meta_path.is_file():
        raise RuntimeError(f"Expected parsed HTML outputs missing in {parsed_dir}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    page_count = int(manifest.get("total_pages") or 0)
    if page_count == 0:
        raise RuntimeError("Drop-guard triggered: 0 parsed HTML pages available. Aborting BEFORE cloud writes.")

    if not is_partial_test and page_count < min_page_floor:
        raise RuntimeError(
            f"Drop-guard triggered: crawled only {page_count} pages (minimum floor={min_page_floor}). "
            "Pass --min-page-floor or --limit/--page-ids for partial smoke tests."
        )

    failed_ids = manifest.get("failed_ids") or []
    fallback_reused_ids = manifest.get("fallback_reused_ids") or []
    failed_count = len(failed_ids)
    fallback_count = len(fallback_reused_ids)
    unrecovered_failed = max(0, failed_count - fallback_count)
    failure_ratio = failed_count / max(1, page_count + unrecovered_failed)
    if failed_count > 0 and max_failure_ratio >= 0 and failure_ratio > max_failure_ratio:
        raise RuntimeError(
            f"Drop-guard triggered: {failed_count} page(s) failed in Pass 2 "
            f"({failure_ratio:.1%} > max_failure_ratio={max_failure_ratio:.1%}, fallback_cached={fallback_count}). "
            "Aborting BEFORE cloud writes."
        )
    if failed_count > 0:
        logger.warning(
            "Pass 2 reported %d failed page(s) (%d recovered from cached HTML, %.1f%% <= %.1f%% ceiling).",
            failed_count,
            fallback_count,
            failure_ratio * 100.0,
            max_failure_ratio * 100.0,
        )

    chunk_count = 0
    if "html_chunked" in selected_options:
        if not chunks_path.is_file():
            raise RuntimeError(f"Missing Option 2 HTML chunks JSONL: {chunks_path}")
        with chunks_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    chunk_count += 1
        if chunk_count == 0:
            raise RuntimeError("Drop-guard triggered: Option 2 HTML chunker produced 0 chunks.")

    metrics = {
        "page_count": page_count,
        "parsed_count": int(manifest.get("parsed_count") or 0),
        "reused_count": int(manifest.get("reused_count") or 0),
        "fallback_reused_count": fallback_count,
        "failed_count": failed_count,
        "html_chunk_count": chunk_count,
        "timestamp_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    logger.info(
        "Drop-guard PASSED: pages=%d (newly_parsed=%d, cached=%d, fallback_cached=%d, failed=%d), option2_chunks=%d",
        metrics["page_count"],
        metrics["parsed_count"],
        metrics["reused_count"],
        metrics["fallback_reused_count"],
        metrics["failed_count"],
        metrics["html_chunk_count"],
    )
    return metrics


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Unified MediaWiki `action=parse` HTML pipeline for Option 1 (GCS Layout Parser) and Option 2 (BigQuery)."
    )
    add_common_mediawiki_cli_args(parser)
    _step3.add_common_cloud_cli_args(parser)

    parser.add_argument("--parsed-dir", type=Path, default=DEFAULT_PARSED_DIR)
    parser.add_argument(
        "--options",
        nargs="+",
        choices=["html_native", "html_chunked"],
        default=_env_list("PIPELINE_OPTIONS", ["html_native", "html_chunked"]),
    )
    parser.add_argument(
        "--cloud-steps",
        nargs="+",
        choices=["upload-gcs", "setup-bq", "update-schema", "import-vertex"],
        default=_env_list("CLOUD_STEPS", []),
    )
    parser.add_argument("--skip-crawl", action="store_true", default=_env_bool("SKIP_CRAWL", False))
    parser.add_argument("--skip-cloud", action="store_true", default=_env_bool("SKIP_CLOUD", False))
    parser.add_argument("--run-vertex-import", action="store_true", default=_env_bool("RUN_VERTEX_IMPORT", False))
    parser.add_argument(
        "--materialize-export-table",
        action="store_true",
        default=_env_bool("MATERIALIZE_EXPORT_TABLE", False),
    )
    parser.add_argument("--page-ids", nargs="+", default=None, help="Optional page IDs for smoke tests (e.g. 3687,8159).")
    parser.add_argument("--limit", type=int, default=None, help="Optional max pages for smoke testing.")
    parser.add_argument("--workers", type=int, default=int(os.environ.get("PARSE_WORKERS", "4")))
    parser.add_argument("--force-reparse", action="store_true", default=_env_bool("FORCE_REPARSE", False))
    parser.add_argument(
        "--sync-cache-from-gcs",
        action="store_true",
        default=_env_bool("SYNC_CACHE_FROM_GCS", False),
        help="Restore pages_manifest.json and cached HTML pages from GCS before crawling (ideal for stateless Cloud Run Jobs).",
    )
    parser.add_argument("--max-tokens", type=int, default=int(os.environ.get("CHUNK_MAX_TOKENS", "450")))
    parser.add_argument("--min-page-floor", type=int, default=int(os.environ.get("MIN_PAGE_FLOOR", "500")))
    parser.add_argument(
        "--max-failure-ratio",
        type=float,
        default=float(os.environ.get("MAX_FAILURE_RATIO", "0.05")),
        help="Maximum Pass 2 page failure ratio allowed by drop-guard before aborting cloud writes (default: 0.05).",
    )
    parser.add_argument("--dry-run", action="store_true", default=_env_bool("DRY_RUN", False))
    return parser


def main(argv: Optional[List[str]] = None) -> None:
    args = build_parser().parse_args(argv)
    page_ids = _step1._parse_page_ids_arg(args.page_ids)
    is_partial_test = bool(page_ids or args.limit)

    if not args.skip_crawl:
        if args.sync_cache_from_gcs and not args.skip_cloud and not args.force_reparse:
            _step3.restore_cache_from_gcs(
                source_project=args.source_project,
                bucket_name=args.gcs_bucket,
                parsed_html_dir=args.parsed_dir,
                gcs_prefix=args.gcs_prefix,
                download_html_pages=True,
                dry_run=args.dry_run,
            )
        _step1.crawl_parsed_html_wiki(
            output_dir=args.parsed_dir,
            api_url=args.api_url,
            gcs_bucket=args.gcs_bucket,
            gcs_prefix=args.gcs_prefix,
            page_ids=page_ids,
            limit=args.limit,
            workers=args.workers,
            maxlag=args.maxlag,
            force_reparse=args.force_reparse,
            bypass_proxy=args.bypass_proxy,
            cookie_file=args.cookie_file,
        )

    if "html_chunked" in args.options:
        _step2.build_html_chunks_dataset(parsed_dir=args.parsed_dir, max_tokens=args.max_tokens)

    verify_outputs(
        parsed_dir=args.parsed_dir,
        selected_options=args.options,
        min_page_floor=args.min_page_floor,
        is_partial_test=is_partial_test,
        max_failure_ratio=args.max_failure_ratio,
    )

    if args.skip_cloud:
        logger.info("--skip-cloud enabled; local build complete.")
        return

    steps = list(args.cloud_steps) if args.cloud_steps else ["upload-gcs", "setup-bq"]
    if args.run_vertex_import:
        if "update-schema" not in steps:
            steps.append("update-schema")
        if "import-vertex" not in steps:
            steps.append("import-vertex")

    _step3.run_cloud_deployment(
        options=args.options,
        steps=steps,
        source_project=args.source_project,
        bq_project=args.bq_project,
        gcs_bucket=args.gcs_bucket,
        gcs_prefix=args.gcs_prefix,
        bq_location=args.bq_location,
        bq_source_dataset=args.bq_source_dataset,
        bq_view_dataset=args.bq_view_dataset,
        vertex_project=args.vertex_project,
        vertex_project_number=args.vertex_project_number,
        vertex_location=args.vertex_location,
        html_native_datastore_id=args.html_native_datastore_id,
        html_chunked_datastore_id=args.html_chunked_datastore_id,
        parsed_html_dir=args.parsed_dir,
        materialize_export_table=args.materialize_export_table,
        reconciliation_mode=args.reconciliation_mode,
        use_incremental_manifest=args.use_incremental_manifest,
        html_chunk_size=args.html_chunk_size,
        import_timeout_seconds=args.import_timeout,
        no_wait=args.no_wait,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    main()
