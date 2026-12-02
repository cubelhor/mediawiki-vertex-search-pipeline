"""Shared MediaWiki API client, 3-project GCP config defaults, logging, title normalization, and security utilities."""

from __future__ import annotations

import argparse
import hashlib
import http.cookiejar
import json
import logging
import os
import re
import sys
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple
from urllib.parse import quote

ROOT_DIR = Path(__file__).resolve().parent

# Prevent Windows cp1252 console crashes when printing Unicode wiki titles/symbols
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        try:
            _stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass

# ---------------------------------------------------------------------------
# Shared MediaWiki & 3-Project GCP Defaults (Single Source of Truth)
# ---------------------------------------------------------------------------
DEFAULT_API_URL = os.environ.get("MEDIAWIKI_API_URL", "https://aow.eu.airbus.corp/api.php")
WIKI_BASE_ARTICLE_URL = os.environ.get("MEDIAWIKI_BASE_ARTICLE_URL", "https://aow.eu.airbus.corp/wiki/")
REQUEST_TIMEOUT_SECONDS = 30

# Project 1 — Ingestion, Cloud Run Job, Artifact Registry, Cloud Build, and GCS staging (`ing-dev`)
DEFAULT_SOURCE_PROJECT = os.environ.get("SOURCE_GCP_PROJECT", "prj-c9ec-ing-ds-dev-ec")
DEFAULT_GCP_REGION = os.environ.get("GCP_REGION", "europe-west4")
DEFAULT_GCS_BUCKET = os.environ.get("WIKI_GCS_BUCKET", "aow-mediawiki-ew4-c9ec")
DEFAULT_GCS_PREFIX = os.environ.get("WIKI_GCS_PREFIX", "")

# Project 2 — Data Domain BigQuery native tables & Authorized Views (`data-dom`)
DEFAULT_BQ_PROJECT = os.environ.get("BQ_GCP_PROJECT", "prj-c9ec-data-dom-dev-ec")
DEFAULT_BQ_LOCATION = os.environ.get("BQ_LOCATION", "europe-west4")
DEFAULT_BQ_SOURCE_DATASET = os.environ.get("BQ_SOURCE_DATASET", "aow_ew4")
DEFAULT_BQ_VIEW_DATASET = os.environ.get("BQ_AUTHORIZED_VIEW_DATASET", "wiki_vertex_authorized_ew4")

# Project 3 — Cross-project Vertex AI Search consumer project (`everyday-dev`)
# Note: Discovery Engine (Vertex AI Search) only supports multi-regions (`eu`, `us`, `global`), not `europe-west4`.
DEFAULT_VERTEX_PROJECT = os.environ.get("TARGET_VERTEX_PROJECT", "prj-7efd-everydai-dev-4f9a")
DEFAULT_VERTEX_PROJECT_NUMBER = os.environ.get("TARGET_VERTEX_PROJECT_NUMBER", "7016082038")
DEFAULT_VERTEX_LOCATION = os.environ.get("VERTEX_LOCATION", "eu")
DEFAULT_HTML_NATIVE_DATASTORE_ID = os.environ.get(
    "VERTEX_HTML_NATIVE_DATASTORE_ID", "gemini-enterprise-wiki-html-native"
)
DEFAULT_HTML_CHUNKED_DATASTORE_ID = os.environ.get(
    "VERTEX_HTML_CHUNKED_DATASTORE_ID", "gemini-enterprise-wiki-html-chunked"
)
# Legacy datastore IDs kept for 4-way evaluation in `4_evaluate.py`
DEFAULT_RAW_DATASTORE_ID = os.environ.get("VERTEX_RAW_DATASTORE_ID", "gemini-enterprise-wiki-raw")
DEFAULT_CHUNKED_DATASTORE_ID = os.environ.get("VERTEX_CHUNKED_DATASTORE_ID", "gemini-enterprise-wiki-chunked")

# System / non-article even namespaces excluded from wiki knowledge crawl
DEFAULT_EXCLUDED_EVEN_NAMESPACES = {
    2,    # User
    6,    # File / Image
    8,    # MediaWiki UI messages
    10,   # Template (expanded natively by MediaWiki action=parse)
    828,  # Scribunto Lua Module
}

_INVISIBLE_CHARS_RE = re.compile(r"[\u200b\u200c\u200d\u200e\u200f\ufeff]")
_WHITESPACE_TOKEN_RE = re.compile(r"\S+")
_MULTI_SPACE_RE = re.compile(r"\s+")

_RETRYABLE_MW_ERROR_CODES = frozenset(
    {
        "maxlag",
        "ratelimited",
        "internal_api_error_DBConnectionError",
        "internal_api_error_DBQueryError",
        "internal_api_error_DBQueryTimeoutError",
        "readonly",
    }
)

_WINDOWS_RESERVED_STEMS = {
    "con", "prn", "aux", "nul",
    *(f"com{i}" for i in range(1, 10)),
    *(f"lpt{i}" for i in range(1, 10)),
}


def get_logger(name: str) -> logging.Logger:
    """Return a consistently formatted logger suitable for both local CLI and GCP Cloud Logging."""
    root_logger = logging.getLogger()
    if not root_logger.handlers:
        logging.basicConfig(
            level=os.environ.get("LOG_LEVEL", "INFO").upper(),
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
            stream=sys.stdout,
        )
    return logging.getLogger(name)


logger = get_logger("wiki_utils")


def strip_invisible_chars(value: str) -> str:
    return _INVISIBLE_CHARS_RE.sub("", value or "")


def validate_https_url(url: str) -> str:
    if not (url or "").lower().startswith("https://"):
        raise ValueError(f"Refusing insecure non-HTTPS URL: {url!r}")
    return url


def safe_child_path(base_dir: Path, unsafe_filename: str, max_stem_len: int = 100) -> Path:
    """Sanitize an untrusted filename (Windows/macOS/Linux safe) and strictly enforce directory containment."""
    resolved_base = base_dir.resolve()
    cleaned = strip_invisible_chars(unsafe_filename)
    cleaned = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', "_", cleaned).strip(" .")
    if not cleaned:
        cleaned = "unnamed"

    p = Path(cleaned)
    suffix = p.suffix
    stem = p.stem[:max_stem_len].rstrip(" ._") or "unnamed"
    if stem.lower() in _WINDOWS_RESERVED_STEMS:
        stem = f"mw_{stem}"

    candidate = (resolved_base / f"{stem}{suffix}").resolve()
    if not candidate.is_relative_to(resolved_base):
        raise ValueError(f"Path traversal blocked for filename: {unsafe_filename!r}")
    return candidate


def make_rfc1034_id(raw_value: object, fallback: str = "doc-0") -> str:
    """Build a deterministic RFC-1034-compliant document ID (1-63 chars, [a-z0-9-] only)."""
    raw_str = strip_invisible_chars(str(raw_value or fallback)).strip().lower()
    slug = re.sub(r"[^a-z0-9-]+", "-", raw_str)
    slug = re.sub(r"-{2,}", "-", slug).strip("-")
    if not slug:
        slug = fallback.lower()
    if not slug[0].isalnum():
        slug = f"d-{slug}".strip("-")
    if len(slug) > 63:
        digest = hashlib.sha256(raw_str.encode("utf-8")).hexdigest()[:8]
        slug = f"{slug[:54].rstrip('-')}-{digest}"
    return slug


def estimate_tokens(text: str) -> int:
    """Approximate LLM/embedding token count (~1.3x whitespace-delimited tokens)."""
    return int(len(_WHITESPACE_TOKEN_RE.findall(text or "")) * 1.3)


def canonical_wiki_uri(title: str, base_url: str = WIKI_BASE_ARTICLE_URL) -> str:
    clean_title = strip_invisible_chars(title).strip().replace(" ", "_")
    return f"{base_url}{quote(clean_title, safe=':_/-().')}"


def mw_canonical_title_key(title: str) -> str:
    """MediaWiki `first-letter` canonical title key: case-insensitive namespace + capitalized first title letter."""
    cleaned = _MULTI_SPACE_RE.sub(" ", strip_invisible_chars(title or "").strip().lstrip(":").replace("_", " "))
    if not cleaned:
        return ""
    if ":" in cleaned:
        ns_part, rest = cleaned.split(":", 1)
        rest = rest.strip()
        return f"{ns_part.strip().lower()}:{rest[0].upper() + rest[1:]}" if rest else ns_part.strip().lower()
    return cleaned[0].upper() + cleaned[1:]


def clean_category_name(raw_cat: str) -> str:
    cleaned = strip_invisible_chars(raw_cat or "").strip()
    if "|" in cleaned:
        cleaned = cleaned.split("|", 1)[0].strip()
    if cleaned.lower().startswith("category:"):
        cleaned = cleaned[len("category:") :].strip()
    return _MULTI_SPACE_RE.sub(" ", cleaned.replace("_", " ")).strip()


def merge_unique_strings(*iterables: Iterable[str]) -> List[str]:
    seen = set()
    out: List[str] = []
    for it in iterables:
        for item in it or ():
            val = strip_invisible_chars(str(item)).strip()
            if val and val.lower() not in seen:
                seen.add(val.lower())
                out.append(val)
    return out


def to_vertex_struct_doc(flat_row: Dict[str, Any]) -> Dict[str, Any]:
    """Convert a flat BigQuery row dict into a Vertex AI Search `Document` JSONL object (`id` + `structData`)."""
    doc_id = str(flat_row["id"])
    struct_data = {k: v for k, v in flat_row.items() if k != "id" and v is not None}
    return {"id": doc_id, "structData": struct_data}


def is_generator_advancing(continue_token: Dict[str, Any]) -> bool:
    """Return True if a MediaWiki `continue` token advances the primary `allpages` generator."""
    return any(k.startswith(("gap", "ap")) and k.endswith("continue") for k in (continue_token or {}))


def add_common_mediawiki_cli_args(parser: argparse.ArgumentParser) -> None:
    """Attach standard MediaWiki API URL, corporate proxy, SSO cookie, and maxlag flags."""
    parser.add_argument("--api-url", default=DEFAULT_API_URL, help="MediaWiki api.php HTTPS URL (default: %(default)s).")
    parser.add_argument(
        "--bypass-proxy",
        action="store_true",
        help="Ignore HTTP_PROXY/HTTPS_PROXY environment variables for direct internal .airbus.corp access.",
    )
    parser.add_argument(
        "--cookie-file",
        default=None,
        help="Optional Netscape cookies.txt file for corporate SSO authentication (or set MEDIAWIKI_COOKIE).",
    )
    parser.add_argument(
        "--maxlag",
        type=int,
        default=15,
        help="MediaWiki maxlag threshold in seconds (automatically retries with backoff if exceeded).",
    )


def _load_cookie_jar(cookie_file_path: str) -> http.cookiejar.CookieJar:
    """Load cookies from a local Netscape `cookies.txt` or LWP cookie file safely."""
    resolved = Path(cookie_file_path).expanduser().resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f"Cookie file not found: {resolved}")
    if resolved.stat().st_size > 2 * 1024 * 1024:
        raise ValueError(f"Cookie file unreasonably large (>2MB): {resolved}")

    for jar_cls in (http.cookiejar.MozillaCookieJar, http.cookiejar.LWPCookieJar):
        try:
            jar = jar_cls(str(resolved))
            jar.load(ignore_discard=True, ignore_expires=True)
            return jar
        except Exception:
            continue
    raise ValueError(f"Could not parse cookie file {resolved} (expected Netscape cookies.txt or LWP format).")


def create_mediawiki_session(bypass_proxy: bool = False, cookie_file: Optional[str] = None):
    """Build a hardened `requests.Session` with retries, Airbus PKI CA support, proxy bypass, and optional SSO cookies."""
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry

    ca_bundle = (
        os.environ.get("MEDIAWIKI_CA_BUNDLE")
        or os.environ.get("REQUESTS_CA_BUNDLE")
        or os.environ.get("SSL_CERT_FILE")
    )
    if not ca_bundle:
        try:
            import truststore  # type: ignore

            truststore.inject_into_ssl()
        except Exception:
            pass

    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": "AirbusWikiVertexSync/2.0 (Python requests; action=parse RAG ingestion)",
            "Accept": "application/json",
        }
    )
    if ca_bundle:
        session.verify = ca_bundle
    if bypass_proxy:
        session.trust_env = False

    effective_cookie_file = cookie_file or os.environ.get("MEDIAWIKI_COOKIE_FILE", "").strip()
    if effective_cookie_file:
        session.cookies.update(_load_cookie_jar(effective_cookie_file))

    raw_cookie_header = os.environ.get("MEDIAWIKI_COOKIE", "").strip()
    if raw_cookie_header:
        session.headers["Cookie"] = raw_cookie_header

    retry = Retry(
        total=5,
        connect=4,
        read=4,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET", "POST"]),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def check_mediawiki_api_payload(data: Dict[str, object], context: str = "MediaWiki API") -> None:
    """Raise RuntimeError if MediaWiki returned an HTTP-200 application-level `error` object."""
    if not isinstance(data, dict):
        raise RuntimeError(f"{context} returned non-JSON object: {type(data)!r}")
    err = data.get("error")
    if err:
        code = err.get("code", "") if isinstance(err, dict) else ""
        if code == "readapidenied":
            raise RuntimeError(
                f"{context} returned `readapidenied` (authentication required). "
                "Configure MEDIAWIKI_BOT_USER & MEDIAWIKI_BOT_PASSWORD or pass `--cookie-file cookies.txt`."
            )
        raise RuntimeError(f"{context} error: {json.dumps(err, ensure_ascii=False)}")


def mw_api_request(
    session,
    api_url: str,
    params: Optional[Dict[str, str]] = None,
    data: Optional[Dict[str, str]] = None,
    method: str = "GET",
    timeout: int = REQUEST_TIMEOUT_SECONDS,
    context: str = "MediaWiki API",
    max_app_retries: int = 5,
) -> Dict[str, Any]:
    """Execute a MediaWiki API call with TLS/proxy/SSO HTML diagnostics and `maxlag` HTTP-200 backoff."""
    import requests

    validate_https_url(api_url)
    method_upper = method.upper()
    if method_upper not in {"GET", "POST"}:
        raise ValueError(f"Unsupported HTTP method for MediaWiki API: {method!r}")

    for attempt in range(1, max_app_retries + 1):
        try:
            if method_upper == "POST":
                resp = session.post(api_url, params=params, data=data, timeout=timeout)
            else:
                resp = session.get(api_url, params=params, timeout=timeout)
        except requests.exceptions.SSLError as ssl_err:
            raise RuntimeError(
                f"{context}: SSL certificate verification failed against Airbus internal PKI. "
                "Export MEDIAWIKI_CA_BUNDLE=/path/to/airbus-ca.crt or install `truststore`."
            ) from ssl_err
        except requests.exceptions.ProxyError as proxy_err:
            raise RuntimeError(
                f"{context}: Corporate proxy blocked access to {api_url}. Re-run with `--bypass-proxy`."
            ) from proxy_err

        if resp.status_code in {401, 403, 407}:
            proxy_hint = " Re-run with `--bypass-proxy`." if getattr(session, "trust_env", True) else ""
            raise RuntimeError(
                f"{context}: HTTP {resp.status_code} from {api_url}.{proxy_hint} "
                "If SSO is required, set MEDIAWIKI_COOKIE / `--cookie-file` or MEDIAWIKI_BOT_USER."
            )

        resp.raise_for_status()

        content_type = (resp.headers.get("Content-Type") or "").lower()
        try:
            payload = resp.json()
        except ValueError as json_err:
            if "text/html" in content_type or resp.text.lstrip().startswith("<"):
                raise RuntimeError(
                    f"{context}: Received HTML instead of JSON from {api_url} (likely SSO login redirect). "
                    "Pass `--cookie-file cookies.txt` or set MEDIAWIKI_BOT_USER & MEDIAWIKI_BOT_PASSWORD."
                ) from json_err
            raise RuntimeError(f"{context}: Invalid non-JSON response from {api_url}.") from json_err

        if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
            err_code = str(payload["error"].get("code") or "")
            if err_code in _RETRYABLE_MW_ERROR_CODES and attempt < max_app_retries:
                retry_hdr = resp.headers.get("Retry-After", "")
                try:
                    wait_secs = min(max(float(retry_hdr), 1.0), 30.0)
                except ValueError:
                    wait_secs = min(2.0 ** attempt, 30.0)
                logger.warning(
                    "[%s] Transient MediaWiki `%s` (attempt %d/%d); backing off %.1fs...",
                    context,
                    err_code,
                    attempt,
                    max_app_retries,
                    wait_secs,
                )
                time.sleep(wait_secs)
                continue

        check_mediawiki_api_payload(payload, context=context)
        return payload

    raise RuntimeError(f"{context}: Exhausted {max_app_retries} retries against {api_url}.")


def maybe_login_mediawiki(session, api_url: str, timeout: int = REQUEST_TIMEOUT_SECONDS) -> None:
    """Authenticate once per session via MediaWiki BotPassword if MEDIAWIKI_BOT_USER & MEDIAWIKI_BOT_PASSWORD are set."""
    if getattr(session, "_mw_logged_in", False):
        return

    bot_user = os.environ.get("MEDIAWIKI_BOT_USER", "").strip()
    bot_password = os.environ.get("MEDIAWIKI_BOT_PASSWORD", "").strip()
    if not bot_user or not bot_password:
        return

    tok_data = mw_api_request(
        session,
        api_url,
        params={"action": "query", "meta": "tokens", "type": "login", "format": "json"},
        method="GET",
        timeout=timeout,
        context="MediaWiki login token fetch",
    )
    login_token = tok_data.get("query", {}).get("tokens", {}).get("logintoken")
    if not login_token:
        raise RuntimeError("Failed to retrieve MediaWiki logintoken.")

    login_data = mw_api_request(
        session,
        api_url,
        data={
            "action": "login",
            "lgname": bot_user,
            "lgpassword": bot_password,
            "lgtoken": login_token,
            "format": "json",
        },
        method="POST",
        timeout=timeout,
        context="MediaWiki login",
    )
    result = login_data.get("login", {}).get("result")
    if result != "Success":
        reason = login_data.get("login", {}).get("reason", "unknown reason")
        raise RuntimeError(f"MediaWiki login failed (result={result!r}): {reason}")

    setattr(session, "_mw_logged_in", True)
    logger.info("Authenticated to MediaWiki API as %s", bot_user)


def discover_all_knowledge_namespaces(
    session,
    api_url: str,
    include_talk: bool = False,
    include_user: bool = False,
) -> List[Tuple[int, str]]:
    """Query `meta=siteinfo&siprop=namespaces` and return all active article/domain namespaces."""
    payload = mw_api_request(
        session,
        api_url,
        params={"action": "query", "meta": "siteinfo", "siprop": "namespaces", "format": "json"},
        method="GET",
        timeout=REQUEST_TIMEOUT_SECONDS,
        context="MediaWiki siteinfo discovery",
    )
    ns_map = payload.get("query", {}).get("namespaces", {})
    excluded = set(DEFAULT_EXCLUDED_EVEN_NAMESPACES)
    if include_user:
        excluded.discard(2)

    selected: List[Tuple[int, str]] = []
    for ns_info in ns_map.values():
        ns_id = int(ns_info.get("id", -1))
        if ns_id < 0 or (not include_talk and ns_id % 2 == 1) or ns_id in excluded:
            continue
        ns_name = str(ns_info.get("*") or ns_info.get("canonical") or "Main")
        selected.append((ns_id, ns_name))

    selected.sort(key=lambda item: item[0])
    return selected or [(0, "Main")]
