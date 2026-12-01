"""Evaluate and compare Vertex AI Search datastores / AI Applications against a Golden Dataset.

Measures both stages independently for an apples-to-apples RAG comparison across page-level (`CONTENT_REQUIRED`)
and chunk-level (`NO_CONTENT` BigQuery) datastores:
  - Stage A (Retrieval — `SearchService.search`):
      Hit@1, Recall@3, Recall@5, MRR@10 normalized by canonical `page_id` (or canonical URL without `#fragment`).
  - Stage B (Grounded Generation — `ConversationalSearchService.answer_query`, with SummarySpec fallback):
      Citation Accuracy, Key-Fact Match, Vertex Native Grounding Score, Negative Refusal Rate (unanswerable queries),
      and P50 / P95 Latency (ms).
  - Optional Tier 2 (`--judge`):
      Blinded Vertex AI Gemini Judge scoring Completeness (0 / 0.5 / 1) and Groundedness (0 / 1) without seeing
      datastore identities.

Outputs (written to `--output-dir`):
  - `eval_scorecard.md`   — Executive leaderboard (Overall + Gold/SME vs. AI-generated + per-category + disagreements)
  - `eval_comparison.csv` — Side-by-side spreadsheet ready for Google Sheets / SME spot-check
  - `eval_raw.json`       — Full structured payload for reproducibility
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import re
import statistics
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import unquote, urlparse

import requests

from wiki_utils import (
    DEFAULT_CHUNKED_DATASTORE_ID,
    DEFAULT_GCP_REGION,
    DEFAULT_HTML_CHUNKED_DATASTORE_ID,
    DEFAULT_HTML_NATIVE_DATASTORE_ID,
    DEFAULT_RAW_DATASTORE_ID,
    DEFAULT_VERTEX_LOCATION,
    DEFAULT_VERTEX_PROJECT,
    get_logger,
    safe_child_path,
)

logger = get_logger("4_evaluate")
ROOT = Path(__file__).resolve().parent
DEFAULT_OUTPUT_DIR = ROOT / "eval_results"

_GCP_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,29}$")
_LOCATION_RE = re.compile(r"^[a-z][a-z0-9-]{1,29}$")
_RESOURCE_ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$")
_MODEL_ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,63}$")

_REFUSAL_PATTERNS = (
    re.compile(r"\bno\s+(?:mention|information|details|data|record|results?)\b", re.IGNORECASE),
    re.compile(r"\bdoes\s+not\s+(?:mention|contain|provide|include|specify|have)\b", re.IGNORECASE),
    re.compile(r"\bdo\s+not\s+(?:mention|contain|provide|include|have)\b", re.IGNORECASE),
    re.compile(r"\b(?:cannot|can't|could\s+not|unable\s+to)\s+(?:find|answer|determine|locate|provide)\b", re.IGNORECASE),
    re.compile(r"\bnot\s+(?:mentioned|found|present|available|covered|addressed|included|documented)\b", re.IGNORECASE),
    re.compile(r"\bprovided\s+(?:sources|documents|context|information)\s+(?:do|does)\s+not\b", re.IGNORECASE),
    re.compile(r"\binsufficient\s+information\b", re.IGNORECASE),
    re.compile(r"\bno\s+relevant\s+(?:information|sources|documents|content)\b", re.IGNORECASE),
)

_SKIPPED_REFUSAL_REASONS = frozenset(
    {
        "NO_RELEVANT_CONTENT",
        "LOW_GROUNDED_ANSWER",
        "OUT_OF_DOMAIN_QUERY_IGNORED",
        "NON_ANSWER_SEEKING_QUERY_IGNORED",
        "NON_ANSWER_SEEKING_QUERY_IGNORED_V2",
        "UNHELPFUL_ANSWER",
    }
)


@dataclass
class GoldenQuery:
    query_id: str
    query_type: str
    question: str
    expected_url: str = ""
    expected_page_id: Optional[int] = None
    expected_answer: str = ""
    required_facts: List[str] = field(default_factory=list)
    notes: str = ""
    is_negative: bool = False


@dataclass
class ResolvedTarget:
    label: str
    datastore_id: str
    engine_id: Optional[str]
    is_unstructured: bool


@dataclass
class QueryTargetResult:
    query_id: str
    target_label: str
    retrieval_rank: Optional[int] = None  # 1-indexed rank of expected page_id/url in deduplicated top-K
    top_pages: List[str] = field(default_factory=list)  # Deduplicated "page_id:title" list
    retrieved_contexts: List[str] = field(default_factory=list)
    search_latency_ms: float = 0.0
    answer_text: str = ""
    answer_mode: str = ""  # "answer_query" or "summary_fallback"
    answer_latency_ms: float = 0.0
    grounding_score: Optional[float] = None
    skipped_reasons: List[str] = field(default_factory=list)
    cited_urls: List[str] = field(default_factory=list)
    cited_page_ids: List[int] = field(default_factory=list)
    citation_hit: Optional[bool] = None
    key_fact_score: Optional[float] = None
    missing_facts: List[str] = field(default_factory=list)
    refusal_pass: Optional[bool] = None
    judge_completeness: Optional[float] = None
    judge_groundedness: Optional[float] = None
    judge_rationale: str = ""
    error: str = ""


def validate_gcp_project(project_id: str) -> str:
    if not _GCP_PROJECT_RE.match(project_id or ""):
        raise ValueError(f"Invalid GCP project ID: {project_id!r}")
    return project_id


def validate_location(location: str) -> str:
    if not _LOCATION_RE.match(location or ""):
        raise ValueError(f"Invalid GCP location: {location!r}")
    return location


def validate_resource_id(resource_id: str) -> str:
    if not _RESOURCE_ID_RE.match(resource_id or ""):
        raise ValueError(f"Invalid Discovery Engine resource ID: {resource_id!r}")
    return resource_id


def validate_model_id(model_id: str) -> str:
    if not _MODEL_ID_RE.match(model_id or ""):
        raise ValueError(f"Invalid Vertex Gemini model ID: {model_id!r}")
    return model_id


def canonicalize_wiki_url(url: str) -> str:
    """Normalize a wiki URL by stripping `#fragment`, trailing slashes, and decoding percent-encoding."""
    raw = (url or "").strip()
    if not raw or not raw.lower().startswith(("http://", "https://")):
        return ""
    parsed = urlparse(raw)
    path = unquote(parsed.path).rstrip("/").replace(" ", "_")
    return f"{parsed.scheme.lower()}://{parsed.netloc.lower()}{path}".lower()


def _extract_first_url(text: str) -> str:
    m = re.search(r"https?://[^\s)\]>\"']+", text or "")
    return m.group(0).rstrip(".,;:") if m else ""


def _parse_int_opt(val: Any) -> Optional[int]:
    if val is None or val == "":
        return None
    try:
        num = int(float(str(val).strip()))
        return num if num > 0 else None
    except (ValueError, TypeError):
        return None


def _parse_required_facts(raw: str) -> List[str]:
    if not raw or not raw.strip():
        return []
    return [part.strip() for part in raw.split("|") if part.strip()]


def load_golden_dataset(dataset_path: Path) -> List[GoldenQuery]:
    """Load Golden Queries from TSV, CSV, or JSONL (auto-detects delimiter and column naming variants)."""
    if not dataset_path.is_file():
        raise FileNotFoundError(f"Golden dataset file not found: {dataset_path}")

    suffix = dataset_path.suffix.lower()
    raw_rows: List[Dict[str, str]] = []

    if suffix == ".jsonl":
        with dataset_path.open("r", encoding="utf-8-sig") as fh:
            for line in fh:
                if line.strip():
                    obj = json.loads(line)
                    raw_rows.append({str(k): ("" if v is None else str(v)) for k, v in obj.items()})
    else:
        delimiter = "\t" if suffix == ".tsv" else ","
        text = dataset_path.read_text(encoding="utf-8-sig")
        first_line = text.splitlines()[0] if text.splitlines() else ""
        if "\t" in first_line and suffix != ".csv":
            delimiter = "\t"
        reader = csv.DictReader(text.splitlines(), delimiter=delimiter)
        for row in reader:
            raw_rows.append({(k or "").strip(): (v or "").strip() for k, v in row.items()})

    queries: List[GoldenQuery] = []
    for idx, row in enumerate(raw_rows, start=1):
        norm = {k.lower().strip(): v for k, v in row.items()}
        question = norm.get("question") or norm.get("query") or ""
        if not question.strip():
            continue

        qid = norm.get("id") or norm.get("query_id") or f"Q{idx:02d}"
        qtype = norm.get("type") or norm.get("category") or "Targeted"
        notes = norm.get("notes") or norm.get("source") or ""

        expected_url = norm.get("expected source url") or norm.get("expected_url") or norm.get("uri") or ""
        expected_answer = (
            norm.get("expected ground-truth answer")
            or norm.get("expected source & ground-truth answer")
            or norm.get("expected_answer")
            or norm.get("answer")
            or ""
        )
        if not expected_url and expected_answer:
            expected_url = _extract_first_url(expected_answer)
        if expected_url.lower().startswith("none"):
            expected_url = ""

        expected_page_id = _parse_int_opt(
            norm.get("expected page id") or norm.get("expected_page_id") or norm.get("page_id")
        )
        required_facts = _parse_required_facts(
            norm.get("required facts") or norm.get("required_facts") or norm.get("key_facts") or ""
        )

        is_negative = (
            "negative" in qtype.lower()
            or "unanswerable" in qtype.lower()
            or "unanswerable" in expected_answer.lower()[:40]
            or (not expected_url and expected_page_id is None and "not in" in expected_answer.lower())
        )

        queries.append(
            GoldenQuery(
                query_id=qid,
                query_type=qtype,
                question=question.strip(),
                expected_url=expected_url.strip(),
                expected_page_id=expected_page_id,
                expected_answer=expected_answer.strip(),
                required_facts=required_facts,
                notes=notes.strip(),
                is_negative=is_negative,
            )
        )

    if not queries:
        raise ValueError(f"No valid queries parsed from {dataset_path}")
    return queries


def _extract_page_id_from_doc_id(doc_id: str) -> Optional[int]:
    """Infer numeric wiki `page_id` from standardized IDs like `page-3687`, `chunk-3687-026`, `html-chunk-3687-026`."""
    m = re.search(r"(?:^|-)(\d+)(?:-\d+)?$", doc_id or "")
    return int(m.group(1)) if m else None


def _struct_to_dict(struct_obj: Any) -> Dict[str, Any]:
    if struct_obj is None:
        return {}
    if isinstance(struct_obj, dict):
        return struct_obj
    try:
        return dict(struct_obj)
    except Exception:
        return {}


def extract_hit_identity(result_obj: Any) -> Tuple[Optional[int], str, str, str]:
    """Return `(page_id, title, canonical_url, snippet_text)` from a Discovery Engine `SearchResult`."""
    chunk = getattr(result_obj, "chunk", None)
    doc = getattr(result_obj, "document", None)

    struct: Dict[str, Any] = {}
    doc_id = str(getattr(result_obj, "id", "") or "")
    title = ""
    uri = ""
    snippet = ""

    if chunk is not None and (getattr(chunk, "content", "") or getattr(chunk, "id", "")):
        doc_meta = getattr(chunk, "document_metadata", None)
        struct = _struct_to_dict(getattr(doc_meta, "struct_data", None))
        title = str(struct.get("page_title") or struct.get("title") or getattr(doc_meta, "title", "") or "")
        uri = str(struct.get("uri") or getattr(doc_meta, "uri", "") or "")
        snippet = str(getattr(chunk, "content", "") or "")
        doc_id = str(getattr(chunk, "name", "") or doc_id)
    elif doc is not None:
        struct = _struct_to_dict(getattr(doc, "struct_data", None))
        derived = _struct_to_dict(getattr(doc, "derived_struct_data", None))
        doc_id = str(getattr(doc, "id", "") or doc_id)
        title = str(struct.get("page_title") or struct.get("title") or derived.get("title") or "")
        uri = str(struct.get("uri") or derived.get("link") or "")
        snippet = str(struct.get("content") or "")
        if not snippet:
            snippets = derived.get("snippets") or []
            if snippets and isinstance(snippets[0], dict):
                snippet = str(snippets[0].get("snippet") or "")

    page_id = _parse_int_opt(struct.get("page_id"))
    if page_id is None:
        page_id = _extract_page_id_from_doc_id(doc_id)

    return page_id, title, canonicalize_wiki_url(uri), snippet[:600]


def extract_reference_identities(references: Sequence[Any]) -> Tuple[List[int], List[str]]:
    """Extract cited `(page_ids, canonical_urls)` from `Answer.Reference` items across all 3 reference types."""
    page_ids: List[int] = []
    urls: List[str] = []

    for ref in references or []:
        for attr in ("chunk_info", "unstructured_document_info", "structured_document_info"):
            info = getattr(ref, attr, None)
            if info is None:
                continue
            struct: Dict[str, Any] = {}
            raw_uri = ""
            doc_path = ""
            if attr == "chunk_info":
                dm = getattr(info, "document_metadata", None)
                struct = _struct_to_dict(getattr(dm, "struct_data", None))
                raw_uri = str(struct.get("uri") or getattr(dm, "uri", "") or "")
                doc_path = str(getattr(info, "chunk", "") or "")
            else:
                struct = _struct_to_dict(getattr(info, "struct_data", None))
                raw_uri = str(struct.get("uri") or getattr(info, "uri", "") or "")
                doc_path = str(getattr(info, "document", "") or "")

            pid = _parse_int_opt(struct.get("page_id"))
            if pid is None and doc_path:
                m = re.search(r"/documents/([^/]+)", doc_path)
                if m:
                    pid = _extract_page_id_from_doc_id(m.group(1))
            if pid is not None and pid not in page_ids:
                page_ids.append(pid)

            canon = canonicalize_wiki_url(raw_uri)
            if canon and canon not in urls:
                urls.append(canon)

    return page_ids, urls


def match_expected_page(
    expected_page_id: Optional[int],
    expected_url: str,
    candidate_page_id: Optional[int],
    candidate_url: str,
) -> bool:
    if expected_page_id is not None and candidate_page_id is not None:
        return int(expected_page_id) == int(candidate_page_id)
    exp_canon = canonicalize_wiki_url(expected_url)
    cand_canon = canonicalize_wiki_url(candidate_url)
    if exp_canon and cand_canon:
        return exp_canon == cand_canon
    return False


def score_key_facts(answer_text: str, required_facts: Sequence[str]) -> Tuple[Optional[float], List[str]]:
    """Return `(fraction_matched, missing_facts)` supporting `a||b` synonym alternatives inside each fact token."""
    if not required_facts:
        return None, []
    haystack = re.sub(r"\s+", " ", (answer_text or "")).lower()
    matched = 0
    missing: List[str] = []
    for fact in required_facts:
        alternatives = [alt.strip() for alt in fact.split("||") if alt.strip()]
        if any(alt.lower() in haystack for alt in alternatives):
            matched += 1
        else:
            missing.append(fact)
    return round(matched / len(required_facts), 4), missing


def is_clean_refusal(answer_text: str, skipped_reasons: Sequence[str]) -> bool:
    """Return True if an unanswerable negative query was cleanly declined without hallucinating."""
    if any(r in _SKIPPED_REFUSAL_REASONS for r in skipped_reasons):
        return True
    text = (answer_text or "").strip()
    if not text:
        return True
    return any(pat.search(text) for pat in _REFUSAL_PATTERNS)


def _get_client_options(location: str):
    from google.api_core.client_options import ClientOptions

    if location and location != "global":
        return ClientOptions(api_endpoint=f"{location}-discoveryengine.googleapis.com")
    return None


def resolve_targets(
    project_id: str,
    location: str,
    target_specs: Sequence[str],
    dry_run: bool = False,
    engine_client: Any = None,
    datastore_client: Any = None,
) -> List[ResolvedTarget]:
    """Resolve ONLY the explicitly listed `--targets` (`label=datastore_id` or `label=datastore_id:engine_id`).

    When `:engine_id` is omitted, looks up ONLY engines attached to the explicitly requested datastore IDs and
    prefers an exact match on `engine.display_name == label` (or `engine_id == label`), ignoring all other
    unrelated datastores/apps in the project.
    """
    proj = validate_gcp_project(project_id)
    loc = validate_location(location)

    parsed_specs: List[Tuple[str, str, Optional[str]]] = []
    for raw in target_specs:
        if "=" in raw:
            label, rhs = raw.split("=", 1)
            label = label.strip()
        else:
            rhs = raw.strip()
            label = rhs.split(":", 1)[0].strip()

        if ":" in rhs:
            ds_id, eng_id = (p.strip() for p in rhs.split(":", 1))
        else:
            ds_id = rhs.strip()
            eng_id = None

        validate_resource_id(ds_id)
        if eng_id:
            validate_resource_id(eng_id)
        parsed_specs.append((label, ds_id, eng_id))

    requested_ds_ids = {ds_id for _, ds_id, _ in parsed_specs}
    needs_engine_lookup = any(eng_id is None for _, _, eng_id in parsed_specs)

    # Map requested datastore_id -> list of (eng_id, display_name) for engines ONLY bound to that requested datastore
    engines_for_ds: Dict[str, List[Tuple[str, str]]] = {ds_id: [] for ds_id in requested_ds_ids}
    if not dry_run and needs_engine_lookup:
        from google.cloud import discoveryengine_v1 as v1

        opts = _get_client_options(loc)
        parent = f"projects/{proj}/locations/{loc}/collections/default_collection"
        try:
            eng_client = engine_client or v1.EngineServiceClient(client_options=opts)
            for eng in eng_client.list_engines(parent=parent):
                ds_ids = list(getattr(eng, "data_store_ids", []) or [])
                if len(ds_ids) == 1 and ds_ids[0] in requested_ds_ids:
                    e_id = str(eng.name).split("/")[-1]
                    disp = str(getattr(eng, "display_name", "") or "").strip()
                    engines_for_ds[ds_ids[0]].append((e_id, disp))
            matched_total = sum(len(v) for v in engines_for_ds.values())
            logger.info(
                "Matched %d Engine(s) strictly across the %d requested datastore(s) (ignoring all other apps in %s/%s).",
                matched_total,
                len(requested_ds_ids),
                proj,
                loc,
            )
        except Exception as exc:
            logger.warning(
                "Could not list Engines automatically (%s); will query requested datastores directly or use explicit engine IDs.",
                exc,
            )

    resolved: List[ResolvedTarget] = []
    for label, ds_id, eng_id in parsed_specs:
        if eng_id is None and not dry_run:
            candidates = engines_for_ds.get(ds_id) or []
            label_low = label.lower()
            exact = [e_id for e_id, disp in candidates if disp.lower() == label_low or e_id.lower() == label_low]
            if exact:
                eng_id = exact[0]
            elif len(candidates) == 1:
                eng_id = candidates[0][0]
            elif len(candidates) > 1:
                logger.warning(
                    "Multiple apps connect to %s (%s) and none matched label %r; specify `%s=%s:<engine_id>` to pin one.",
                    ds_id,
                    ", ".join(f"{disp} ({e_id})" for e_id, disp in candidates),
                    label,
                    label,
                    ds_id,
                )

        if eng_id:
            validate_resource_id(eng_id)

        is_unstructured = "html-native" in ds_id.lower() or "unstructured" in ds_id.lower()
        if not dry_run:
            from google.cloud import discoveryengine_v1 as v1

            opts = _get_client_options(loc)
            ds_client = datastore_client or v1.DataStoreServiceClient(client_options=opts)
            ds_name = f"projects/{proj}/locations/{loc}/collections/default_collection/dataStores/{ds_id}"
            try:
                ds_obj = ds_client.get_data_store(name=ds_name)
                is_unstructured = ds_obj.content_config == v1.DataStore.ContentConfig.CONTENT_REQUIRED
            except Exception as exc:
                logger.warning("Could not inspect DataStore %s (%s); inferred unstructured=%s", ds_id, exc, is_unstructured)

        resolved.append(
            ResolvedTarget(
                label=label,
                datastore_id=ds_id,
                engine_id=eng_id,
                is_unstructured=is_unstructured,
            )
        )
    return resolved


def evaluate_single_query_on_target(
    project_id: str,
    location: str,
    target: ResolvedTarget,
    query: GoldenQuery,
    top_k: int = 10,
    search_client: Any = None,
    conv_client: Any = None,
) -> QueryTargetResult:
    """Run Stage A (`search`) + Stage B (`answer_query` or `SummarySpec` fallback) for one query & target."""
    from google.cloud import discoveryengine_v1 as v1

    opts = _get_client_options(location)
    s_client = search_client or v1.SearchServiceClient(client_options=opts)
    c_client = conv_client or v1.ConversationalSearchServiceClient(client_options=opts)

    res = QueryTargetResult(query_id=query.query_id, target_label=target.label)

    if target.engine_id:
        serving_config = (
            f"projects/{project_id}/locations/{location}/collections/default_collection/"
            f"engines/{target.engine_id}/servingConfigs/default_search"
        )
    else:
        serving_config = (
            f"projects/{project_id}/locations/{location}/collections/default_collection/"
            f"dataStores/{target.datastore_id}/servingConfigs/default_search"
        )

    # --- Stage A: Retrieval (`SearchService.search`) ---
    content_spec = v1.SearchRequest.ContentSearchSpec(
        search_result_mode=(
            v1.SearchRequest.ContentSearchSpec.SearchResultMode.CHUNKS
            if target.is_unstructured
            else v1.SearchRequest.ContentSearchSpec.SearchResultMode.DOCUMENTS
        ),
        chunk_spec=(
            v1.SearchRequest.ContentSearchSpec.ChunkSpec(num_previous_chunks=1, num_next_chunks=1)
            if target.is_unstructured
            else None
        ),
        summary_spec=(
            v1.SearchRequest.ContentSearchSpec.SummarySpec(
                summary_result_count=5,
                include_citations=True,
                ignore_adversarial_query=True,
                ignore_non_summary_seeking_query=False,
                ignore_low_relevant_content=True,
            )
            if not target.engine_id
            else None
        ),
    )

    search_req = v1.SearchRequest(
        serving_config=serving_config,
        query=query.question,
        page_size=max(top_k, 10),
        content_search_spec=content_spec,
    )

    t0 = time.perf_counter()
    try:
        search_pager = s_client.search(request=search_req)
        raw_results = list(search_pager.results)
        res.search_latency_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    except Exception as exc:
        res.search_latency_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        res.error = f"Search failed: {exc}"
        return res

    # Deduplicate retrieved results by canonical page_id / canonical URL for apples-to-apples ranking metrics
    seen_page_keys: set = set()
    unique_rank = 0
    for item in raw_results:
        pid, title, canon_url, snippet = extract_hit_identity(item)
        dedup_key = f"pid:{pid}" if pid is not None else (f"url:{canon_url}" if canon_url else f"t:{title.lower()}")
        if dedup_key in seen_page_keys:
            continue
        seen_page_keys.add(dedup_key)
        unique_rank += 1
        if len(res.top_pages) < 5:
            res.top_pages.append(f"{pid or '?'}:{title or canon_url}")
        if snippet and len(res.retrieved_contexts) < 5:
            res.retrieved_contexts.append(snippet)

        if not query.is_negative and res.retrieval_rank is None:
            if match_expected_page(query.expected_page_id, query.expected_url, pid, canon_url):
                res.retrieval_rank = unique_rank
        if unique_rank >= top_k:
            break

    # --- Stage B: Grounded Answer Generation ---
    if target.engine_id:
        ans_req = v1.AnswerQueryRequest(
            serving_config=serving_config,
            query=v1.Query(text=query.question),
            answer_generation_spec=v1.AnswerQueryRequest.AnswerGenerationSpec(
                include_citations=True,
                ignore_adversarial_query=True,
                ignore_non_answer_seeking_query=False,
                ignore_low_relevant_content=True,
            ),
            grounding_spec=v1.AnswerQueryRequest.GroundingSpec(include_grounding_supports=True),
            search_spec=v1.AnswerQueryRequest.SearchSpec(
                search_params=v1.AnswerQueryRequest.SearchSpec.SearchParams(
                    max_return_results=5,
                    search_result_mode=(
                        v1.SearchRequest.ContentSearchSpec.SearchResultMode.CHUNKS
                        if target.is_unstructured
                        else v1.SearchRequest.ContentSearchSpec.SearchResultMode.DOCUMENTS
                    ),
                )
            ),
        )
        t1 = time.perf_counter()
        try:
            ans_resp = c_client.answer_query(request=ans_req)
            res.answer_latency_ms = round((time.perf_counter() - t1) * 1000.0, 1)
            res.answer_mode = "answer_query"
            ans = ans_resp.answer
            res.answer_text = str(getattr(ans, "answer_text", "") or "").strip()
            gs = getattr(ans, "grounding_score", None)
            if gs is not None and float(gs) > 0:
                res.grounding_score = round(float(gs), 4)
            res.skipped_reasons = [
                getattr(r, "name", str(r)) for r in (getattr(ans, "answer_skipped_reasons", []) or [])
            ]
            cited_pids, cited_urls = extract_reference_identities(getattr(ans, "references", []) or [])
            res.cited_page_ids = cited_pids
            res.cited_urls = cited_urls
        except Exception as exc:
            res.answer_latency_ms = round((time.perf_counter() - t1) * 1000.0, 1)
            res.error = f"AnswerQuery failed: {exc}"
    else:
        res.answer_mode = "summary_fallback"
        res.answer_latency_ms = res.search_latency_ms
        summary = getattr(search_pager, "summary", None)
        if summary is not None:
            res.answer_text = str(getattr(summary, "summary_text", "") or "").strip()
            res.skipped_reasons = [
                getattr(r, "name", str(r)) for r in (getattr(summary, "summary_skipped_reasons", []) or [])
            ]
            sm = getattr(summary, "summary_with_metadata", None)
            refs = getattr(sm, "references", []) if sm is not None else []
            for r in refs or []:
                canon = canonicalize_wiki_url(str(getattr(r, "uri", "") or ""))
                if canon and canon not in res.cited_urls:
                    res.cited_urls.append(canon)
                doc_path = str(getattr(r, "document", "") or "")
                m = re.search(r"/documents/([^/]+)", doc_path)
                if m:
                    pid = _extract_page_id_from_doc_id(m.group(1))
                    if pid is not None and pid not in res.cited_page_ids:
                        res.cited_page_ids.append(pid)

    # --- Deterministic Tier 1 Scoring ---
    if query.is_negative:
        res.refusal_pass = is_clean_refusal(res.answer_text, res.skipped_reasons)
    else:
        res.citation_hit = any(
            match_expected_page(query.expected_page_id, query.expected_url, pid, "")
            for pid in res.cited_page_ids
        ) or any(
            match_expected_page(query.expected_page_id, query.expected_url, None, url)
            for url in res.cited_urls
        )
        score, missing = score_key_facts(res.answer_text, query.required_facts)
        res.key_fact_score = score
        res.missing_facts = missing

    return res


def run_blinded_gemini_judge(
    judge_project: str,
    judge_region: str,
    judge_model: str,
    query: GoldenQuery,
    candidate_answer: str,
    access_token: str,
) -> Tuple[Optional[float], Optional[float], str]:
    """Call EU Vertex AI Gemini REST endpoint to score Completeness (0/0.5/1) & Groundedness (0/1) blindly."""
    proj = validate_gcp_project(judge_project)
    region = validate_location(judge_region)
    model = validate_model_id(judge_model)

    endpoint = (
        f"https://{region}-aiplatform.googleapis.com/v1/projects/{proj}/locations/{region}/"
        f"publishers/google/models/{model}:generateContent"
    )
    prompt = (
        "You are a strict enterprise RAG evaluation judge. Evaluate the CANDIDATE ANSWER against the "
        "GROUND TRUTH for the USER QUESTION. Do not reward speculation or unsupported steps.\n\n"
        f"IS_UNANSWERABLE_NEGATIVE_QUERY: {query.is_negative}\n"
        f"USER QUESTION: {query.question}\n"
        f"GROUND TRUTH: {query.expected_answer}\n"
        f"CANDIDATE ANSWER: {candidate_answer or '(empty / no answer returned)'}\n\n"
        "Return ONLY valid JSON with keys:\n"
        '- "completeness": 1.0 (all key facts present, or clean refusal if negative), 0.5 (partially complete), or 0.0 (wrong/missing/hallucinated)\n'
        '- "groundedness": 1.0 (no invented facts/hallucinations) or 0.0 (contains fabricated claims)\n'
        '- "rationale": concise 1-sentence reason (max 25 words)\n'
    )

    resp = requests.post(
        endpoint,
        headers={"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"},
        json={
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.0, "responseMimeType": "application/json"},
        },
        timeout=60,
    )
    resp.raise_for_status()
    payload = resp.json()
    raw_text = (
        payload.get("candidates", [{}])[0]
        .get("content", {})
        .get("parts", [{}])[0]
        .get("text", "")
        .strip()
    )
    return parse_judge_json(raw_text)


def parse_judge_json(raw_text: str) -> Tuple[Optional[float], Optional[float], str]:
    """Parse blinded judge JSON defensively (stripping optional markdown code fences)."""
    cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", (raw_text or "").strip(), flags=re.IGNORECASE)
    obj = json.loads(cleaned)
    comp = float(obj.get("completeness", 0.0))
    grd = float(obj.get("groundedness", 0.0))
    comp = min(1.0, max(0.0, comp))
    grd = min(1.0, max(0.0, grd))
    rationale = str(obj.get("rationale") or "").strip()
    return comp, grd, rationale


def _percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return round(ordered[idx], 1)


def compute_aggregate_metrics(
    queries: Sequence[GoldenQuery],
    results_by_target: Dict[str, List[QueryTargetResult]],
    subset_filter=None,
) -> Dict[str, Dict[str, Any]]:
    """Aggregate Hit@1, Recall@3, Recall@5, MRR@10, Citation, Key-Fact, Refusal, Judge & Latency per target."""
    q_map = {q.query_id: q for q in queries}
    selected_qids = {q.query_id for q in queries if (subset_filter is None or subset_filter(q))}

    summary: Dict[str, Dict[str, Any]] = {}
    for target_label, res_list in results_by_target.items():
        filtered = [r for r in res_list if r.query_id in selected_qids]
        pos = [r for r in filtered if not q_map[r.query_id].is_negative]
        neg = [r for r in filtered if q_map[r.query_id].is_negative]

        def _rate(num: int, den: int) -> Optional[float]:
            return round(num / den, 4) if den > 0 else None

        hit1 = _rate(sum(1 for r in pos if r.retrieval_rank == 1), len(pos))
        rec3 = _rate(sum(1 for r in pos if r.retrieval_rank is not None and r.retrieval_rank <= 3), len(pos))
        rec5 = _rate(sum(1 for r in pos if r.retrieval_rank is not None and r.retrieval_rank <= 5), len(pos))
        mrr10 = (
            round(
                sum((1.0 / r.retrieval_rank) if (r.retrieval_rank is not None and r.retrieval_rank <= 10) else 0.0 for r in pos)
                / len(pos),
                4,
            )
            if pos
            else None
        )
        cit_acc = _rate(sum(1 for r in pos if r.citation_hit), len(pos))

        kf_vals = [r.key_fact_score for r in pos if r.key_fact_score is not None]
        kf_avg = round(statistics.mean(kf_vals), 4) if kf_vals else None

        refusal = _rate(sum(1 for r in neg if r.refusal_pass), len(neg))
        gs_vals = [r.grounding_score for r in pos if r.grounding_score is not None]
        gs_avg = round(statistics.mean(gs_vals), 4) if gs_vals else None

        jc_vals = [r.judge_completeness for r in filtered if r.judge_completeness is not None]
        jg_vals = [r.judge_groundedness for r in filtered if r.judge_groundedness is not None]
        lat_vals = [r.answer_latency_ms for r in filtered if r.answer_latency_ms > 0]

        summary[target_label] = {
            "total_queries": len(filtered),
            "answerable_queries": len(pos),
            "negative_queries": len(neg),
            "hit_at_1": hit1,
            "recall_at_3": rec3,
            "recall_at_5": rec5,
            "mrr_at_10": mrr10,
            "citation_accuracy": cit_acc,
            "key_fact_avg": kf_avg,
            "negative_refusal_rate": refusal,
            "vertex_grounding_avg": gs_avg,
            "judge_completeness_avg": round(statistics.mean(jc_vals), 4) if jc_vals else None,
            "judge_groundedness_avg": round(statistics.mean(jg_vals), 4) if jg_vals else None,
            "p50_latency_ms": _percentile(lat_vals, 50),
            "p95_latency_ms": _percentile(lat_vals, 95),
            "errors": sum(1 for r in filtered if r.error),
        }
    return summary


def detect_disagreements(
    queries: Sequence[GoldenQuery],
    results_by_target: Dict[str, List[QueryTargetResult]],
) -> Dict[str, List[str]]:
    """Return `{query_id: [reasons]}` whenever evaluated targets diverge meaningfully on a query."""
    targets = list(results_by_target.keys())
    if len(targets) < 2:
        return {}

    index: Dict[Tuple[str, str], QueryTargetResult] = {
        (t, r.query_id): r for t, rlist in results_by_target.items() for r in rlist
    }
    disagreements: Dict[str, List[str]] = {}

    for q in queries:
        reasons: List[str] = []
        rows = [index[(t, q.query_id)] for t in targets if (t, q.query_id) in index]
        if q.is_negative:
            refusals = {r.refusal_pass for r in rows}
            if len(refusals) > 1:
                reasons.append("negative_refusal_mismatch")
        else:
            rec5s = {r.retrieval_rank is not None and r.retrieval_rank <= 5 for r in rows}
            if len(rec5s) > 1:
                reasons.append("recall@5_mismatch")
            cits = {bool(r.citation_hit) for r in rows}
            if len(cits) > 1:
                reasons.append("citation_mismatch")
            kfs = [r.key_fact_score for r in rows if r.key_fact_score is not None]
            if len(kfs) >= 2 and (max(kfs) - min(kfs)) >= 0.25:
                reasons.append("key_fact_gap>=0.25")
            jcs = [r.judge_completeness for r in rows if r.judge_completeness is not None]
            if len(jcs) >= 2 and (max(jcs) - min(jcs)) >= 0.5:
                reasons.append("judge_completeness_gap>=0.5")
        if reasons:
            disagreements[q.query_id] = reasons

    return disagreements


def _fmt_pct(val: Optional[float]) -> str:
    return f"{val * 100:.1f}%" if val is not None else "—"


def _fmt_num(val: Optional[float]) -> str:
    return f"{val:.3f}" if val is not None else "—"


def write_evaluation_reports(
    output_dir: Path,
    queries: Sequence[GoldenQuery],
    targets: Sequence[ResolvedTarget],
    results_by_target: Dict[str, List[QueryTargetResult]],
) -> Tuple[Path, Path, Path]:
    """Write `eval_scorecard.md`, `eval_comparison.csv`, and `eval_raw.json`."""
    output_dir.mkdir(parents=True, exist_ok=True)
    overall = compute_aggregate_metrics(queries, results_by_target)
    gold_only = compute_aggregate_metrics(queries, results_by_target, lambda q: "sme" in q.notes.lower())
    silver_only = compute_aggregate_metrics(queries, results_by_target, lambda q: "ai generated" in q.notes.lower())
    disagreements = detect_disagreements(queries, results_by_target)

    # 1. Markdown Scorecard
    targets_desc = ", ".join(f"`{t.label}` (engine={t.engine_id or 'summary_fallback'})" for t in targets)
    md_lines: List[str] = [
        "# Vertex AI Search Datastore Evaluation Scorecard",
        "",
        f"- **Queries evaluated:** {len(queries)} "
        f"(Answerable: {sum(1 for q in queries if not q.is_negative)}, Negative/Unanswerable: {sum(1 for q in queries if q.is_negative)})",
        f"- **Targets:** {targets_desc}",
        f"- **Contested / Disagreement queries flagged for SME review:** {len(disagreements)}",
        "",
        "## Overall Leaderboard (All Queries)",
        "",
        "| Target | Hit@1 | Recall@3 | Recall@5 | MRR@10 | Citation Acc | Key-Fact Avg | Neg Refusal | Judge Comp | Judge Grd | P50 (ms) | Errors |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for t in targets:
        m = overall[t.label]
        md_lines.append(
            f"| `{t.label}` | {_fmt_pct(m['hit_at_1'])} | {_fmt_pct(m['recall_at_3'])} | {_fmt_pct(m['recall_at_5'])} "
            f"| {_fmt_num(m['mrr_at_10'])} | {_fmt_pct(m['citation_accuracy'])} | {_fmt_pct(m['key_fact_avg'])} "
            f"| {_fmt_pct(m['negative_refusal_rate'])} | {_fmt_pct(m['judge_completeness_avg'])} "
            f"| {_fmt_pct(m['judge_groundedness_avg'])} | {m['p50_latency_ms']:.0f} | {m['errors']} |"
        )

    for section_name, agg in (("SME Gold Subset", gold_only), ("AI-Generated Silver Subset", silver_only)):
        if any(v["total_queries"] > 0 for v in agg.values()):
            md_lines.extend(
                [
                    "",
                    f"## {section_name}",
                    "",
                    "| Target | Queries | Hit@1 | Recall@5 | MRR@10 | Citation Acc | Key-Fact Avg | Neg Refusal |",
                    "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
                ]
            )
            for t in targets:
                m = agg[t.label]
                md_lines.append(
                    f"| `{t.label}` | {m['total_queries']} | {_fmt_pct(m['hit_at_1'])} | {_fmt_pct(m['recall_at_5'])} "
                    f"| {_fmt_num(m['mrr_at_10'])} | {_fmt_pct(m['citation_accuracy'])} | {_fmt_pct(m['key_fact_avg'])} "
                    f"| {_fmt_pct(m['negative_refusal_rate'])} |"
                )

    if disagreements:
        md_lines.extend(["", "## Disagreement Queries (Priority SME Review)", ""])
        q_map = {q.query_id: q for q in queries}
        for qid, reasons in disagreements.items():
            q = q_map[qid]
            md_lines.append(f"- **{qid}** (`{q.query_type}` — {', '.join(reasons)}): {q.question}")

    md_path = safe_child_path(output_dir, "eval_scorecard.md")
    md_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")

    # 2. Side-by-Side Comparison CSV (ready for Google Sheets)
    csv_path = safe_child_path(output_dir, "eval_comparison.csv")
    idx_map = {(t, r.query_id): r for t, rlist in results_by_target.items() for r in rlist}
    header = ["ID", "Type", "Notes", "Question", "Expected URL", "Expected Answer", "Disagreement"]
    for t in targets:
        p = t.label
        header.extend(
            [
                f"{p} | Rank",
                f"{p} | CiteHit",
                f"{p} | KeyFact",
                f"{p} | Refusal",
                f"{p} | JudgeComp",
                f"{p} | Answer",
                f"{p} | Top5Pages",
                f"{p} | LatencyMs",
            ]
        )

    with csv_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(header)
        for q in queries:
            row_out: List[Any] = [
                q.query_id,
                q.query_type,
                q.notes,
                q.question,
                q.expected_url,
                q.expected_answer,
                "; ".join(disagreements.get(q.query_id, [])),
            ]
            for t in targets:
                r = idx_map.get((t.label, q.query_id))
                if r is None:
                    row_out.extend(["", "", "", "", "", "", "", ""])
                else:
                    row_out.extend(
                        [
                            r.retrieval_rank if r.retrieval_rank is not None else "MISS",
                            "" if r.citation_hit is None else r.citation_hit,
                            "" if r.key_fact_score is None else r.key_fact_score,
                            "" if r.refusal_pass is None else r.refusal_pass,
                            "" if r.judge_completeness is None else r.judge_completeness,
                            r.answer_text or (f"[ERROR] {r.error}" if r.error else ""),
                            " | ".join(r.top_pages),
                            r.answer_latency_ms,
                        ]
                    )
            writer.writerow(row_out)

    # 3. Full Raw JSON
    json_path = safe_child_path(output_dir, "eval_raw.json")
    raw_payload = {
        "targets": [t.__dict__ for t in targets],
        "overall_metrics": overall,
        "gold_metrics": gold_only,
        "silver_metrics": silver_only,
        "disagreements": disagreements,
        "results": {t: [r.__dict__ for r in rlist] for t, rlist in results_by_target.items()},
    }
    json_path.write_text(json.dumps(raw_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    logger.info("Wrote evaluation reports: %s, %s, %s", md_path, csv_path, json_path)
    return md_path, csv_path, json_path


def run_evaluation(
    dataset_path: Path,
    target_specs: Sequence[str],
    vertex_project: str = DEFAULT_VERTEX_PROJECT,
    vertex_location: str = DEFAULT_VERTEX_LOCATION,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    top_k: int = 10,
    enable_judge: bool = False,
    judge_project: Optional[str] = None,
    judge_region: str = DEFAULT_GCP_REGION,
    judge_model: str = "gemini-2.5-flash",
    dry_run: bool = False,
) -> Dict[str, Dict[str, Any]]:
    """Run full 2-stage benchmark across all specified Vertex AI Search targets."""
    proj = validate_gcp_project(vertex_project)
    loc = validate_location(vertex_location)
    queries = load_golden_dataset(dataset_path)
    targets = resolve_targets(proj, loc, target_specs, dry_run=dry_run)

    logger.info("Loaded %d golden queries (%d negative) for %d target(s).", len(queries), sum(q.is_negative for q in queries), len(targets))
    for t in targets:
        logger.info(
            "  Target `%s`: datastore=%s, engine=%s, mode=%s",
            t.label,
            t.datastore_id,
            t.engine_id or "(none -> SummarySpec fallback)",
            "CHUNKS (CONTENT_REQUIRED)" if t.is_unstructured else "DOCUMENTS (NO_CONTENT)",
        )

    if dry_run:
        logger.info("[DRY-RUN] Validation complete; skipping live Discovery Engine API calls.")
        return {}

    from google.cloud import discoveryengine_v1 as v1

    opts = _get_client_options(loc)
    search_client = v1.SearchServiceClient(client_options=opts)
    conv_client = v1.ConversationalSearchServiceClient(client_options=opts)

    judge_token = ""
    if enable_judge:
        import google.auth
        from google.auth.transport.requests import Request as GoogleAuthRequest

        creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        creds.refresh(GoogleAuthRequest())
        judge_token = str(creds.token or "")

    results_by_target: Dict[str, List[QueryTargetResult]] = {t.label: [] for t in targets}

    for target in targets:
        logger.info("Evaluating target `%s` across %d queries...", target.label, len(queries))
        for idx, q in enumerate(queries, start=1):
            r = evaluate_single_query_on_target(
                project_id=proj,
                location=loc,
                target=target,
                query=q,
                top_k=top_k,
                search_client=search_client,
                conv_client=conv_client,
            )
            if enable_judge and judge_token and not r.error:
                try:
                    jc, jg, jrat = run_blinded_gemini_judge(
                        judge_project=judge_project or proj,
                        judge_region=judge_region,
                        judge_model=judge_model,
                        query=q,
                        candidate_answer=r.answer_text,
                        access_token=judge_token,
                    )
                    r.judge_completeness = jc
                    r.judge_groundedness = jg
                    r.judge_rationale = jrat
                except Exception as exc:
                    logger.warning("Judge call failed for %s / %s: %s", target.label, q.query_id, exc)
            results_by_target[target.label].append(r)
            if idx % 5 == 0 or idx == len(queries):
                logger.info("  [%s] Completed %d/%d queries.", target.label, idx, len(queries))

    write_evaluation_reports(output_dir, queries, targets, results_by_target)
    return compute_aggregate_metrics(queries, results_by_target)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Benchmark Vertex AI Search datastores / AI Applications against a Golden Dataset (TSV/CSV/JSONL)."
    )
    parser.add_argument(
        "--dataset",
        type=Path,
        required=True,
        help="Path to golden dataset TSV/CSV/JSONL file.",
    )
    parser.add_argument(
        "--targets",
        nargs="+",
        default=[
            f"GE-html-raw-AOW={DEFAULT_HTML_NATIVE_DATASTORE_ID}",
            f"GE-html-processed-AOW={DEFAULT_HTML_CHUNKED_DATASTORE_ID}",
            f"GE-processed-AOW={DEFAULT_CHUNKED_DATASTORE_ID}",
            f"GE-raw-AOW={DEFAULT_RAW_DATASTORE_ID}",
        ],
        help=(
            "Target specs (`label=datastore_id` or `label=datastore_id:engine_id`). "
            "Defaults strictly to the 4 Airbus OpenWiki datastores and their matching connected AI Apps."
        ),
    )
    parser.add_argument("--vertex-project", default=DEFAULT_VERTEX_PROJECT)
    parser.add_argument("--vertex-location", default=DEFAULT_VERTEX_LOCATION)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--top-k", type=int, default=10, help="Retrieval depth for MRR@K / Recall@K (default: 10).")
    parser.add_argument(
        "--judge",
        action="store_true",
        help="Enable Tier 2 blinded Vertex AI Gemini Judge for Completeness (0/0.5/1) & Groundedness (0/1).",
    )
    parser.add_argument("--judge-project", default=None, help="GCP project for Vertex Gemini Judge (default: --vertex-project).")
    parser.add_argument(
        "--judge-region",
        default=DEFAULT_GCP_REGION,
        help=f"EU region for Gemini Judge (default: {DEFAULT_GCP_REGION}).",
    )
    parser.add_argument("--judge-model", default="gemini-2.5-flash", help="Vertex Gemini Judge model (default: gemini-2.5-flash).")
    parser.add_argument("--dry-run", action="store_true", help="Validate dataset & targets without calling GCP APIs.")
    return parser


def main(argv: Optional[List[str]] = None) -> None:
    args = build_parser().parse_args(argv)
    run_evaluation(
        dataset_path=args.dataset,
        target_specs=args.targets,
        vertex_project=args.vertex_project,
        vertex_location=args.vertex_location,
        output_dir=args.output_dir,
        top_k=args.top_k,
        enable_judge=args.judge,
        judge_project=args.judge_project,
        judge_region=args.judge_region,
        judge_model=args.judge_model,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    main()
