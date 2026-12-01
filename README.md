# Airbus MediaWiki (`action=parse`) → Vertex AI Search Pipeline

Lean 4-stage ingestion, deployment, and benchmarking pipeline powered by MediaWiki's native **`action=parse`** renderer (zero custom wikitext/template parsing, zero `mwparserfromhell` dependency).

---

## Architecture Overview

MediaWiki expands all templates (`GlossaryEntry`, `Infobox Equipment`, `DMS`, `ECM`, `{{#switch}}`, tables) natively into clean HTML once, feeding both retrieval architectures cleanly across Airbus's 3-project GCP topology:

1. **Option 1 (`html_native` → `gemini-enterprise-wiki-html-native` / `GE-html-raw-AOW`):** Standalone sanitized `.html` files + `metadata.jsonl` in GCS (`ing-dev`) → Vertex AI Search **`CONTENT_REQUIRED` + Layout Parser + 500-token auto-chunker (`include_ancestor_headings=True`)**. Defaults to `INCREMENTAL` reconciliation (`metadata_incremental.jsonl`) to avoid full daily Layout Parser re-parse fees.
2. **Option 2 (`html_chunked` → `gemini-enterprise-wiki-html-chunked` / `GE-html-processed-AOW`):** Lightweight stdlib `html.parser` converts the exact same `.html` files into clean ~450-token Markdown chunks (preserving tables, heading-embedded links, breadcrumbs, and `#section` deep links) → **BigQuery Authorized View (`data-dom`)** → Vertex AI Search (`NO_CONTENT`).

| File | Stage | Responsibility |
| :--- | :--- | :--- |
| `wiki_utils.py` | **Shared Core** | MediaWiki HTTP/TLS/PKI/SSO/BotPassword client, namespace discovery, 3-project GCP defaults, RFC-1034 IDs & path-containment guards. |
| `1_crawl_html.py` | **Stage 1 (Crawl + Option 1)** | Fast `action=query` metadata & redirect alias discovery + polite concurrent `action=parse` HTML crawl with `revid` cache, active-HTML sanitization, and Option 1 GCS manifests. |
| `2_chunk_html.py` | **Stage 2 (Option 2)** | Zero-dependency stdlib HTML → Markdown section chunker emitting 18-column BigQuery JSONL (`chunks_bq.jsonl`) with `#section` anchor URIs. |
| `3_deploy_gcp.py` | **Stage 3 (Cloud Deploy)** | Parallel GCS upload (`ing-dev`), BigQuery native table + Authorized View (`data-dom`), Vertex AI Search datastore creation, automatic `categories` schema configuration (`keyPropertyMapping='category'` + `retrievable=true`), and import (`everyday-dev`). |
| `4_evaluate.py` | **Stage 4 (Benchmark)** | Two-stage RAG evaluator (`SearchService.search` + `ConversationalSearchService.answer_query`) strictly scoped to the 4 AOW datastores/apps (`GE-html-raw-AOW`, `GE-html-processed-AOW`, `GE-processed-AOW`, `GE-raw-AOW`), with optional blinded EU Gemini `--judge`. |
| `run_pipeline.py` | **Orchestrator** | Runs Stages 1 → 2 → Drop-Guard → Stage 3 in-process (both local corporate laptop and Cloud Run Job entrypoint). |
| `tests/` | **Unit Tests** | Offline unit tests (`python3 -m unittest discover -s tests -v`). |

---

## Quick Start (Windows PowerShell)

### 1. Install Dependencies & Verify Tests
```powershell
pip install -r requirements.txt
python -m unittest discover -s tests -v
```

### 2. One-Time GCS Read Permission (for Option 1 Unstructured HTML)
```powershell
gcloud storage buckets add-iam-policy-binding gs://mediawiki-data-nov-25 --member="serviceAccount:service-7016082038@gcp-sa-discoveryengine.iam.gserviceaccount.com" --role="roles/storage.objectViewer" --project=prj-c9ec-ing-ds-dev-ec
```

### 3. Crawl & Deploy Both Options (`1_crawl_html` → `2_chunk_html` → `3_deploy_gcp`)
```powershell
# Fast 2-page local smoke test (no cloud writes)
python run_pipeline.py --bypass-proxy --page-ids 3687,8159 --skip-cloud

# Full OpenWiki crawl (~4-6 min with 4 polite workers) + deploy both Option 1 (GCS) and Option 2 (BQ)
python run_pipeline.py --bypass-proxy --workers 4 --run-vertex-import --materialize-export-table

# Daily incremental refresh (only re-parses changed revids & only sends changed pages to Vertex Layout Parser)
python run_pipeline.py --bypass-proxy --workers 4 --run-vertex-import --use-incremental-manifest --materialize-export-table

# Update Vertex AI Search schema only (enables `retrievable: true` on `categories` with zero re-import)
python 3_deploy_gcp.py --steps update-schema
```
*(Add `--cookie-file cookies.txt` if MediaWiki SSO requires cookies, or `--no-wait` to submit Vertex imports asynchronously.)*

### 4. Benchmark All 4 Live AOW Datastores Against a Golden Dataset
```powershell
# Tier 1 automated metrics (Hit@1, Recall@5, MRR@10, Citation Accuracy, Key-Fact Match, Negative Refusal, Latency)
python 4_evaluate.py --dataset .\airbus_openwiki_golden_dataset_27.tsv

# Optional Tier 2: add blinded EU Vertex Gemini Judge (Completeness & Groundedness)
python 4_evaluate.py --dataset .\airbus_openwiki_golden_dataset_27.tsv --judge
```

---

## Security & 3-Project Governance Notes (`europe-west4`)
- **Ingestion (`prj-c9ec-ing-ds-dev-ec`):** Artifact Registry (`europe-west4`), Cloud Build (`europe-west4`), Cloud Run Job (`europe-west4`, Shared VPC `--vpc-egress=all-traffic`, subnet `100.90.29.64/26`), and GCS staging bucket `gs://mediawiki-data-nov-25`.
- **Data Domain (`prj-c9ec-data-dom-dev-ec`):** BigQuery base dataset `aow_nov_26` & Authorized View dataset `wiki_vertex_authorized` (defaults to `europe-west4` for new datasets; auto-detects existing dataset location for in-place compatibility).
- **Consumer (`prj-7efd-everydai-dev-4f9a`):** Vertex AI Search (`eu` — Discovery Engine requires multi-region `eu`, `us`, or `global`) datastores & AI Applications; optional Gemini Judge in `europe-west4`.
- See `cybersecurity_diagrams/CYBERSECURITY_ARCHITECTURE.md` for full network, firewall (`TCP 443` outbound), and auth sequence diagrams.
