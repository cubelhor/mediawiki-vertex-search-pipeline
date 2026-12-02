"""Stage 3: Deploy Option 1 (Unstructured HTML in GCS + Vertex Layout Parser) & Option 2 (BigQuery Authorized View).

3-Project Enterprise Architecture:
  1. Ingestion (`ing-dev`):   Upload rendered `.html` + `metadata.jsonl` (Option 1) and `chunks_bq.jsonl` (Option 2) to GCS.
  2. Data Domain (`data-dom`): Load Option 2 native BigQuery table (`aow_ew4`), Authorized View (`wiki_vertex_authorized_ew4`),
                               and optional materialized export table.
  3. Consumer (`everyday-dev`): Create/update Vertex AI Search datastores:
                               • `html_native`  -> `CONTENT_REQUIRED` + Layout Parser + 500-token chunker (`INCREMENTAL` default)
                               • `html_chunked` -> `NO_CONTENT` structured BigQuery import (`FULL` default)
"""

from __future__ import annotations

import argparse
import concurrent.futures
import copy
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from wiki_utils import (
    DEFAULT_BQ_LOCATION,
    DEFAULT_BQ_PROJECT,
    DEFAULT_BQ_SOURCE_DATASET,
    DEFAULT_BQ_VIEW_DATASET,
    DEFAULT_GCS_BUCKET,
    DEFAULT_GCS_PREFIX,
    DEFAULT_HTML_CHUNKED_DATASTORE_ID,
    DEFAULT_HTML_NATIVE_DATASTORE_ID,
    DEFAULT_SOURCE_PROJECT,
    DEFAULT_VERTEX_LOCATION,
    DEFAULT_VERTEX_PROJECT,
    DEFAULT_VERTEX_PROJECT_NUMBER,
    get_logger,
)

logger = get_logger("3_deploy_gcp")
ROOT = Path(__file__).resolve().parent

_GCP_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,29}$")
_BQ_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,1023}$")
_GCS_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$")


@dataclass(frozen=True)
class DeployOptionSpec:
    key: str
    label: str
    datastore_id: str
    datastore_display_name: str
    is_unstructured_html: bool
    local_manifest_or_bq_jsonl: Path
    gcs_manifest_or_bq_blob: str
    # Option 1 (Unstructured HTML) fields
    local_html_pages_dir: Optional[Path] = None
    local_incremental_manifest: Optional[Path] = None
    gcs_html_pages_prefix: str = ""
    gcs_incremental_manifest_blob: str = ""
    # Option 2 (BigQuery Authorized View) fields
    bq_source_table: str = ""
    bq_authorized_view: str = ""
    bq_export_table: str = ""


def validate_gcp_project_id(project_id: str) -> str:
    if not _GCP_PROJECT_RE.match(project_id or ""):
        raise ValueError(f"Invalid GCP project ID: {project_id!r}")
    return project_id


def validate_bq_identifier(identifier: str) -> str:
    if not _BQ_IDENT_RE.match(identifier or ""):
        raise ValueError(f"Invalid BigQuery identifier (allow-list [A-Za-z0-9_]): {identifier!r}")
    return identifier


def validate_gcs_bucket(bucket_name: str) -> str:
    cleaned = (bucket_name or "").replace("gs://", "").strip("/")
    if not _GCS_BUCKET_RE.match(cleaned):
        raise ValueError(f"Invalid GCS bucket name: {bucket_name!r}")
    return cleaned


def build_option_specs(
    gcs_prefix: str = DEFAULT_GCS_PREFIX,
    html_native_datastore_id: str = DEFAULT_HTML_NATIVE_DATASTORE_ID,
    html_chunked_datastore_id: str = DEFAULT_HTML_CHUNKED_DATASTORE_ID,
    parsed_html_dir: Optional[Path] = None,
) -> List[DeployOptionSpec]:
    prefix = gcs_prefix.strip("/")
    prefix_part = f"{prefix}/" if prefix else ""
    html_root = parsed_html_dir or (ROOT / "wikimedia-data" / "parsed_html")
    return [
        DeployOptionSpec(
            key="html_native",
            label="Option 1 HTML (GCS Unstructured + Vertex Layout Parser & 500-token Auto-Chunker)",
            datastore_id=html_native_datastore_id,
            datastore_display_name="Airbus Wiki - Option 1 HTML (Vertex Layout Parser)",
            is_unstructured_html=True,
            local_manifest_or_bq_jsonl=html_root / "metadata.jsonl",
            gcs_manifest_or_bq_blob=f"{prefix_part}option1_html/metadata.jsonl",
            local_html_pages_dir=html_root / "pages",
            local_incremental_manifest=html_root / "metadata_incremental.jsonl",
            gcs_html_pages_prefix=f"{prefix_part}option1_html/pages",
            gcs_incremental_manifest_blob=f"{prefix_part}option1_html/metadata_incremental.jsonl",
        ),
        DeployOptionSpec(
            key="html_chunked",
            label="Option 2 HTML (Clean Markdown Manual Chunks via BigQuery Authorized View)",
            datastore_id=html_chunked_datastore_id,
            datastore_display_name="Airbus Wiki - Option 2 HTML (Manual Chunks)",
            is_unstructured_html=False,
            local_manifest_or_bq_jsonl=html_root / "chunks_bq.jsonl",
            gcs_manifest_or_bq_blob=f"{prefix_part}option2_html_chunked/chunks_bq.jsonl",
            bq_source_table="wiki_option2_html_chunks",
            bq_authorized_view="v_wiki_option2_html_chunks",
            bq_export_table="t_wiki_option2_html_chunks_export",
        ),
    ]


def get_bq_schema_fields():
    from google.cloud import bigquery

    return [
        bigquery.SchemaField("id", "STRING", mode="REQUIRED", description="RFC-1034 compliant document ID"),
        bigquery.SchemaField("doc_type", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("ns", "INT64", mode="NULLABLE", description="MediaWiki namespace ID"),
        bigquery.SchemaField("title", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("content", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("page_id", "INT64", mode="NULLABLE"),
        bigquery.SchemaField("page_title", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("section_title", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("chunk_type", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("categories", "STRING", mode="REPEATED"),
        bigquery.SchemaField("referenced_templates", "STRING", mode="REPEATED"),
        bigquery.SchemaField("aliases", "STRING", mode="REPEATED"),
        bigquery.SchemaField("is_redirect", "BOOL", mode="NULLABLE"),
        bigquery.SchemaField("redirect_target", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("uri", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("source_file", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("token_count", "INT64", mode="NULLABLE"),
        bigquery.SchemaField("updated_at", "STRING", mode="NULLABLE"),
    ]


def build_authorized_view_sql(project_id: str, source_dataset: str, source_table: str) -> str:
    proj = validate_gcp_project_id(project_id)
    ds = validate_bq_identifier(source_dataset)
    tbl = validate_bq_identifier(source_table)
    return (
        f"SELECT\n"
        f"  id, doc_type, ns, title, content, page_id, page_title, section_title,\n"
        f"  chunk_type, categories, referenced_templates, aliases, is_redirect,\n"
        f"  redirect_target, uri, source_file, token_count, updated_at\n"
        f"FROM `{proj}.{ds}.{tbl}`\n"
        f"WHERE content IS NOT NULL AND LENGTH(TRIM(content)) > 0"
    )


def upload_to_gcs(
    source_project: str,
    bucket_name: str,
    specs: Sequence[DeployOptionSpec],
    dry_run: bool = False,
    upload_workers: int = 8,
) -> None:
    proj = validate_gcp_project_id(source_project)
    bucket_clean = validate_gcs_bucket(bucket_name)

    for spec in specs:
        if spec.is_unstructured_html:
            pages_dir = spec.local_html_pages_dir
            if pages_dir is None or not pages_dir.is_dir():
                raise FileNotFoundError(f"Missing parsed HTML pages directory: {pages_dir}")
            if not spec.local_manifest_or_bq_jsonl.is_file():
                raise FileNotFoundError(f"Missing Option 1 HTML metadata JSONL: {spec.local_manifest_or_bq_jsonl}")

            html_files = sorted(pages_dir.glob("*.html"))
            manifest_targets = [(spec.local_manifest_or_bq_jsonl, spec.gcs_manifest_or_bq_blob)]
            if (
                spec.local_incremental_manifest
                and spec.local_incremental_manifest.is_file()
                and spec.gcs_incremental_manifest_blob
            ):
                manifest_targets.append((spec.local_incremental_manifest, spec.gcs_incremental_manifest_blob))

            if dry_run:
                logger.info(
                    "[DRY-RUN] Would upload %d .html file(s) -> gs://%s/%s/ and %d manifest JSONL(s)",
                    len(html_files),
                    bucket_clean,
                    spec.gcs_html_pages_prefix,
                    len(manifest_targets),
                )
                continue

            from google.cloud import storage

            client = storage.Client(project=proj)
            bucket = client.bucket(bucket_clean)
            safe_workers = max(1, min(int(upload_workers), 16))
            pages_prefix = spec.gcs_html_pages_prefix.strip("/")

            def _upload_one(local_html: Path) -> None:
                bucket.blob(f"{pages_prefix}/{local_html.name}").upload_from_filename(
                    str(local_html), content_type="text/html; charset=utf-8"
                )

            with concurrent.futures.ThreadPoolExecutor(max_workers=safe_workers) as pool:
                list(pool.map(_upload_one, html_files))

            for local_manifest, blob_name in manifest_targets:
                bucket.blob(blob_name).upload_from_filename(
                    str(local_manifest), content_type="application/jsonl; charset=utf-8"
                )
                logger.info("Uploaded %s -> gs://%s/%s", local_manifest.name, bucket_clean, blob_name)
            logger.info("Uploaded %d HTML page(s) -> gs://%s/%s/", len(html_files), bucket_clean, pages_prefix)
            continue

        if not spec.local_manifest_or_bq_jsonl.is_file():
            raise FileNotFoundError(f"Missing Option 2 chunks JSONL: {spec.local_manifest_or_bq_jsonl}")
        gcs_uri = f"gs://{bucket_clean}/{spec.gcs_manifest_or_bq_blob}"
        if dry_run:
            logger.info(
                "[DRY-RUN] Would upload %s (%d bytes) -> %s",
                spec.local_manifest_or_bq_jsonl,
                spec.local_manifest_or_bq_jsonl.stat().st_size,
                gcs_uri,
            )
            continue

        from google.cloud import storage

        client = storage.Client(project=proj)
        client.bucket(bucket_clean).blob(spec.gcs_manifest_or_bq_blob).upload_from_filename(
            str(spec.local_manifest_or_bq_jsonl), content_type="application/jsonl; charset=utf-8"
        )
        logger.info("Uploaded %s -> %s", spec.local_manifest_or_bq_jsonl.name, gcs_uri)


def setup_bigquery_authorized_views(
    bq_project: str,
    bucket_name: str,
    bq_location: str,
    source_dataset_id: str,
    view_dataset_id: str,
    specs: Sequence[DeployOptionSpec],
    materialize_export_table: bool = False,
    dry_run: bool = False,
) -> None:
    proj = validate_gcp_project_id(bq_project)
    bucket_clean = validate_gcs_bucket(bucket_name)
    src_ds_name = validate_bq_identifier(source_dataset_id)
    view_ds_name = validate_bq_identifier(view_dataset_id)

    for spec in specs:
        if spec.is_unstructured_html:
            logger.info("Skipping BigQuery setup for `%s` (unstructured GCS datastore).", spec.key)
            continue

        src_tbl = validate_bq_identifier(spec.bq_source_table)
        view_name = validate_bq_identifier(spec.bq_authorized_view)
        exp_tbl = validate_bq_identifier(spec.bq_export_table)
        gcs_bq_uri = f"gs://{bucket_clean}/{spec.gcs_manifest_or_bq_blob}"
        view_sql = build_authorized_view_sql(proj, src_ds_name, src_tbl)

        if dry_run:
            logger.info("[DRY-RUN] BigQuery setup for %s:", spec.label)
            logger.info("  1. Load native table `%s.%s.%s` from %s", proj, src_ds_name, src_tbl, gcs_bq_uri)
            logger.info("  2. Create & authorize view `%s.%s.%s`", proj, view_ds_name, view_name)
            if materialize_export_table:
                logger.info("  3. Materialize physical export table `%s.%s.%s`", proj, view_ds_name, exp_tbl)
            continue

        from google.api_core.exceptions import NotFound
        from google.cloud import bigquery

        bq = bigquery.Client(project=proj, location=bq_location)
        dataset_locations: Dict[str, str] = {}
        for ds_id in (src_ds_name, view_ds_name):
            ds_full = f"{proj}.{ds_id}"
            try:
                existing_ds = bq.get_dataset(ds_full)
                actual_loc = existing_ds.location or bq_location
                dataset_locations[ds_id] = actual_loc
                if actual_loc.lower() != bq_location.lower():
                    logger.warning(
                        "Existing BigQuery dataset `%s` is in location `%s` (configured default is `%s`); "
                        "using `%s` for jobs targeting this dataset.",
                        ds_full,
                        actual_loc,
                        bq_location,
                        actual_loc,
                    )
            except NotFound:
                ds_obj = bigquery.Dataset(ds_full)
                ds_obj.location = bq_location
                bq.create_dataset(ds_obj, exists_ok=True)
                dataset_locations[ds_id] = bq_location
                logger.info("Created BigQuery dataset `%s` (%s)", ds_full, bq_location)

        src_location = dataset_locations.get(src_ds_name, bq_location)
        view_location = dataset_locations.get(view_ds_name, bq_location)

        src_table_ref = f"{proj}.{src_ds_name}.{src_tbl}"
        load_config = bigquery.LoadJobConfig(
            schema=get_bq_schema_fields(),
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        bq.load_table_from_uri(gcs_bq_uri, src_table_ref, job_config=load_config, location=src_location).result()
        loaded = bq.get_table(src_table_ref)
        logger.info("Loaded %d rows into native table `%s` (%s)", loaded.num_rows, src_table_ref, src_location)

        view_ref_str = f"{proj}.{view_ds_name}.{view_name}"
        try:
            existing_view = bq.get_table(view_ref_str)
            existing_view.view_query = view_sql
            created_view = bq.update_table(existing_view, ["view_query"])
            logger.info("Updated view `%s` in place", view_ref_str)
        except NotFound:
            view_obj = bigquery.Table(view_ref_str)
            view_obj.view_query = view_sql
            created_view = bq.create_table(view_obj)
            logger.info("Created view `%s`", view_ref_str)

        if src_ds_name != view_ds_name:
            source_dataset = bq.get_dataset(f"{proj}.{src_ds_name}")
            access_entries = list(source_dataset.access_entries)
            auth_entry = bigquery.AccessEntry(
                role=None, entity_type="view", entity_id=created_view.reference.to_api_repr()
            )
            if auth_entry not in access_entries:
                access_entries.append(auth_entry)
                source_dataset.access_entries = access_entries
                bq.update_dataset(source_dataset, ["access_entries"])
                logger.info("Authorized view `%s` on `%s.%s`", view_ref_str, proj, src_ds_name)

        if materialize_export_table:
            exp_ref_str = f"{proj}.{view_ds_name}.{exp_tbl}"
            ctas_sql = (
                f"CREATE OR REPLACE TABLE `{proj}.{view_ds_name}.{exp_tbl}` AS\n"
                f"SELECT * FROM `{proj}.{view_ds_name}.{view_name}`"
            )
            bq.query(ctas_sql, location=view_location).result()
            logger.info("Materialized physical export table `%s` (%s)", exp_ref_str, view_location)


def _get_discovery_client_options(location: str):
    from google.api_core.client_options import ClientOptions

    if location and location != "global":
        return ClientOptions(api_endpoint=f"{location}-discoveryengine.googleapis.com")
    return None


def build_unstructured_html_datastore_config(
    display_name: str,
    chunk_size: int = 500,
    include_ancestor_headings: bool = True,
):
    """Build Discovery Engine `DataStore` proto for Unstructured HTML (`CONTENT_REQUIRED` + Layout Parser + Auto-Chunker)."""
    from google.cloud import discoveryengine_v1 as v1

    bounded_chunk_size = max(100, min(int(chunk_size), 500))
    return v1.DataStore(
        display_name=display_name,
        industry_vertical=v1.IndustryVertical.GENERIC,
        solution_types=[v1.SolutionType.SOLUTION_TYPE_SEARCH],
        content_config=v1.DataStore.ContentConfig.CONTENT_REQUIRED,
        document_processing_config=v1.DocumentProcessingConfig(
            default_parsing_config=v1.DocumentProcessingConfig.ParsingConfig(
                layout_parsing_config=v1.DocumentProcessingConfig.ParsingConfig.LayoutParsingConfig(
                    exclude_html_classes=["navbox", "navbox-inner", "mw-editsection", "toc", "noprint", "catlinks"],
                    exclude_html_elements=["script", "style", "noscript"],
                )
            ),
            chunking_config=v1.DocumentProcessingConfig.ChunkingConfig(
                layout_based_chunking_config=v1.DocumentProcessingConfig.ChunkingConfig.LayoutBasedChunkingConfig(
                    chunk_size=bounded_chunk_size,
                    include_ancestor_headings=bool(include_ancestor_headings),
                )
            ),
        ),
    )


def ensure_datastore(
    vertex_project: str,
    vertex_location: str,
    datastore_id: str,
    display_name: str,
    is_unstructured_html: bool = False,
    chunk_size: int = 500,
) -> str:
    from google.api_core.exceptions import NotFound
    from google.cloud import discoveryengine_v1 as v1

    client = v1.DataStoreServiceClient(client_options=_get_discovery_client_options(vertex_location))
    parent = f"projects/{vertex_project}/locations/{vertex_location}/collections/default_collection"
    datastore_name = f"{parent}/dataStores/{datastore_id}"

    try:
        client.get_data_store(name=datastore_name)
        logger.info("Datastore already exists: %s", datastore_name)
        return datastore_name
    except NotFound:
        pass

    if is_unstructured_html:
        datastore = build_unstructured_html_datastore_config(
            display_name=display_name, chunk_size=chunk_size, include_ancestor_headings=True
        )
    else:
        datastore = v1.DataStore(
            display_name=display_name,
            industry_vertical=v1.IndustryVertical.GENERIC,
            solution_types=[v1.SolutionType.SOLUTION_TYPE_SEARCH],
        )

    operation = client.create_data_store(
        request=v1.CreateDataStoreRequest(parent=parent, data_store_id=datastore_id, data_store=datastore)
    )
    result = operation.result(timeout=600)
    logger.info("Created datastore: %s (unstructured_html=%s)", result.name, is_unstructured_html)
    return result.name


def patch_schema_for_categories(schema_doc: Dict[str, Any]) -> Tuple[Dict[str, Any], bool]:
    """Ensure `properties.categories` has `keyPropertyMapping='category'` and `retrievable=True`.

    Discovery Engine makes `keyPropertyMapping` fields `indexable` and `searchable` natively and
    rejects explicit `indexable`, `searchable`, or `dynamicFacetable` annotations on them (HTTP 400).
    Adding `retrievable=True` ensures `categories` is also returned in search/retrieval payloads.
    """
    updated = copy.deepcopy(schema_doc) if isinstance(schema_doc, dict) else {}
    if "$schema" not in updated:
        updated["$schema"] = "https://json-schema.org/draft/2020-12/schema"
    if "type" not in updated:
        updated["type"] = "object"
    props = updated.get("properties")
    if not isinstance(props, dict):
        props = {}
        updated["properties"] = props

    cat_prop = props.get("categories")
    if not isinstance(cat_prop, dict):
        cat_prop = {}
        props["categories"] = cat_prop
    cat_prop["type"] = "array"

    items = cat_prop.get("items")
    if not isinstance(items, dict):
        items = {}
        cat_prop["items"] = items

    items["type"] = "string"
    if not items.get("keyPropertyMapping"):
        items["keyPropertyMapping"] = "category"
    # Key properties are implicitly indexable & searchable; explicit flags cause 400 InvalidArgument.
    items.pop("indexable", None)
    items.pop("searchable", None)
    items.pop("dynamicFacetable", None)
    items["retrievable"] = True

    return updated, updated != schema_doc


def _parse_schema_proto_to_dict(schema_obj: Any) -> Dict[str, Any]:
    raw_json = getattr(schema_obj, "json_schema", "") or ""
    if raw_json:
        parsed = json.loads(raw_json)
        if isinstance(parsed, dict):
            return parsed
    struct_schema = getattr(schema_obj, "struct_schema", None)
    if struct_schema:
        try:
            from google.protobuf.json_format import MessageToDict

            pb = getattr(struct_schema, "_pb", struct_schema)
            return MessageToDict(pb)
        except Exception:
            return dict(struct_schema)
    return {}


def ensure_datastore_schema(
    vertex_project: str,
    vertex_location: str,
    datastore_id: str,
    timeout_seconds: int = 1800,
    no_wait: bool = False,
    dry_run: bool = False,
) -> bool:
    """Idempotently ensure `categories` (`keyPropertyMapping='category'`) has `retrievable=True` on `default_schema`."""
    dst_proj = validate_gcp_project_id(vertex_project)
    schema_name = (
        f"projects/{dst_proj}/locations/{vertex_location}/collections/default_collection"
        f"/dataStores/{datastore_id}/schemas/default_schema"
    )
    if dry_run:
        logger.info(
            "[DRY-RUN] Ensure Vertex schema `categories` flags "
            "(keyPropertyMapping='category', retrievable=true) on %s",
            schema_name,
        )
        return False

    from google.cloud import discoveryengine_v1 as v1

    schema_client = v1.SchemaServiceClient(client_options=_get_discovery_client_options(vertex_location))
    existing = schema_client.get_schema(name=schema_name)
    current_doc = _parse_schema_proto_to_dict(existing)
    updated_doc, changed = patch_schema_for_categories(current_doc)

    if not changed:
        logger.info("Vertex schema already configures `categories` as retrievable: %s", datastore_id)
        return False

    operation = schema_client.update_schema(
        request=v1.UpdateSchemaRequest(
            schema=v1.Schema(name=schema_name, json_schema=json.dumps(updated_doc)),
        )
    )
    op_name = getattr(getattr(operation, "operation", None), "name", "")
    logger.info(
        "Submitted Vertex schema update for %s: %s (re-indexing in GCP; %s)",
        datastore_id,
        op_name or "operation started",
        "not waiting (--no-wait)" if no_wait else f"waiting up to {timeout_seconds}s...",
    )
    if not no_wait:
        operation.result(timeout=timeout_seconds)
        logger.info(
            "Completed Vertex schema update on %s: categories=%s",
            datastore_id,
            json.dumps(updated_doc["properties"]["categories"]),
        )
    return True


def update_vertex_schemas(
    vertex_project: str,
    vertex_location: str,
    specs: Sequence[DeployOptionSpec],
    html_chunk_size: int = 500,
    timeout_seconds: int = 1800,
    no_wait: bool = False,
    dry_run: bool = False,
) -> None:
    """Ensure datastores exist and configure `categories` as retrievable (`keyPropertyMapping='category'`)."""
    dst_proj = validate_gcp_project_id(vertex_project)
    for spec in specs:
        if not dry_run:
            ensure_datastore(
                vertex_project=dst_proj,
                vertex_location=vertex_location,
                datastore_id=spec.datastore_id,
                display_name=spec.datastore_display_name,
                is_unstructured_html=spec.is_unstructured_html,
                chunk_size=html_chunk_size,
            )
        ensure_datastore_schema(
            vertex_project=dst_proj,
            vertex_location=vertex_location,
            datastore_id=spec.datastore_id,
            timeout_seconds=timeout_seconds,
            no_wait=no_wait,
            dry_run=dry_run,
        )


def import_into_vertex_datastores(
    bq_project: str,
    bucket_name: str,
    view_dataset_id: str,
    vertex_project: str,
    vertex_location: str,
    specs: Sequence[DeployOptionSpec],
    use_materialized_table: bool = False,
    reconciliation_mode: str = "auto",
    use_incremental_manifest: bool = False,
    html_chunk_size: int = 500,
    import_timeout_seconds: int = 3600,
    no_wait: bool = False,
    ensure_schema: bool = True,
    dry_run: bool = False,
) -> None:
    src_proj = validate_gcp_project_id(bq_project)
    dst_proj = validate_gcp_project_id(vertex_project)
    bucket_clean = validate_gcs_bucket(bucket_name)
    view_ds_name = validate_bq_identifier(view_dataset_id)

    for spec in specs:
        effective_mode = reconciliation_mode.lower()
        if effective_mode == "auto":
            effective_mode = "incremental" if spec.is_unstructured_html else "full"

        if spec.is_unstructured_html:
            if (
                use_incremental_manifest
                and effective_mode == "incremental"
                and spec.local_incremental_manifest
                and spec.local_incremental_manifest.is_file()
                and spec.gcs_incremental_manifest_blob
            ):
                if spec.local_incremental_manifest.stat().st_size == 0:
                    logger.info(
                        "0 changed HTML documents in %s; skipping Vertex Layout Parser import for %s.",
                        spec.local_incremental_manifest.name,
                        spec.datastore_id,
                    )
                    continue
                manifest_blob = spec.gcs_incremental_manifest_blob
            else:
                manifest_blob = spec.gcs_manifest_or_bq_blob

            gcs_doc_uri = f"gs://{bucket_clean}/{manifest_blob}"
            if dry_run:
                logger.info("[DRY-RUN] Vertex Unstructured HTML import for %s:", spec.label)
                logger.info(
                    "  Target: projects/%s/locations/%s/collections/default_collection/dataStores/%s "
                    "(CONTENT_REQUIRED + LayoutParser + chunk_size=%d)",
                    dst_proj,
                    vertex_location,
                    spec.datastore_id,
                    html_chunk_size,
                )
                logger.info(
                    "  Source: GcsSource(input_uris=[%r], data_schema='document'), mode=%s",
                    gcs_doc_uri,
                    effective_mode.upper(),
                )
                continue

            from google.cloud import discoveryengine_v1 as v1

            ensure_datastore(
                vertex_project=dst_proj,
                vertex_location=vertex_location,
                datastore_id=spec.datastore_id,
                display_name=spec.datastore_display_name,
                is_unstructured_html=True,
                chunk_size=html_chunk_size,
            )
            if ensure_schema:
                ensure_datastore_schema(
                    vertex_project=dst_proj,
                    vertex_location=vertex_location,
                    datastore_id=spec.datastore_id,
                )
            doc_client = v1.DocumentServiceClient(client_options=_get_discovery_client_options(vertex_location))
            branch_parent = doc_client.branch_path(
                project=dst_proj, location=vertex_location, data_store=spec.datastore_id, branch="0"
            )
            rec_enum = (
                v1.ImportDocumentsRequest.ReconciliationMode.INCREMENTAL
                if effective_mode == "incremental"
                else v1.ImportDocumentsRequest.ReconciliationMode.FULL
            )
            operation = doc_client.import_documents(
                request=v1.ImportDocumentsRequest(
                    parent=branch_parent,
                    gcs_source=v1.GcsSource(input_uris=[gcs_doc_uri], data_schema="document"),
                    reconciliation_mode=rec_enum,
                )
            )
            logger.info("Started Vertex HTML import for %s: %s", spec.datastore_id, operation.operation.name)
            if not no_wait:
                result = operation.result(timeout=import_timeout_seconds)
                logger.info("Completed Vertex HTML import for %s: %s", spec.datastore_id, result)
            continue

        bq_target_obj = validate_bq_identifier(
            spec.bq_export_table if use_materialized_table else spec.bq_authorized_view
        )
        if dry_run:
            logger.info("[DRY-RUN] Vertex BigQuery import for %s:", spec.label)
            logger.info(
                "  Target: projects/%s/locations/%s/collections/default_collection/dataStores/%s",
                dst_proj,
                vertex_location,
                spec.datastore_id,
            )
            logger.info(
                "  Source: BigQuerySource(project_id=%r, dataset_id=%r, table_id=%r, data_schema='custom'), mode=%s",
                src_proj,
                view_ds_name,
                bq_target_obj,
                effective_mode.upper(),
            )
            continue

        from google.cloud import discoveryengine_v1 as v1

        ensure_datastore(
            vertex_project=dst_proj,
            vertex_location=vertex_location,
            datastore_id=spec.datastore_id,
            display_name=spec.datastore_display_name,
            is_unstructured_html=False,
        )
        if ensure_schema:
            ensure_datastore_schema(
                vertex_project=dst_proj,
                vertex_location=vertex_location,
                datastore_id=spec.datastore_id,
            )
        doc_client = v1.DocumentServiceClient(client_options=_get_discovery_client_options(vertex_location))
        branch_parent = doc_client.branch_path(
            project=dst_proj, location=vertex_location, data_store=spec.datastore_id, branch="0"
        )
        rec_enum = (
            v1.ImportDocumentsRequest.ReconciliationMode.INCREMENTAL
            if effective_mode == "incremental"
            else v1.ImportDocumentsRequest.ReconciliationMode.FULL
        )
        operation = doc_client.import_documents(
            request=v1.ImportDocumentsRequest(
                parent=branch_parent,
                bigquery_source=v1.BigQuerySource(
                    project_id=src_proj,
                    dataset_id=view_ds_name,
                    table_id=bq_target_obj,
                    data_schema="custom",
                ),
                id_field="id",
                auto_generate_ids=False,
                reconciliation_mode=rec_enum,
            )
        )
        logger.info("Started Vertex BigQuery import for %s: %s", spec.datastore_id, operation.operation.name)
        if not no_wait:
            result = operation.result(timeout=import_timeout_seconds)
            logger.info("Completed Vertex BigQuery import for %s: %s", spec.datastore_id, result)


def add_common_cloud_cli_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--source-project", default=DEFAULT_SOURCE_PROJECT)
    parser.add_argument("--bq-project", default=DEFAULT_BQ_PROJECT)
    parser.add_argument("--gcs-bucket", default=DEFAULT_GCS_BUCKET)
    parser.add_argument("--gcs-prefix", default=DEFAULT_GCS_PREFIX)
    parser.add_argument("--bq-location", default=DEFAULT_BQ_LOCATION)
    parser.add_argument("--bq-source-dataset", default=DEFAULT_BQ_SOURCE_DATASET)
    parser.add_argument("--bq-view-dataset", default=DEFAULT_BQ_VIEW_DATASET)
    parser.add_argument("--vertex-project", default=DEFAULT_VERTEX_PROJECT)
    parser.add_argument("--vertex-project-number", default=DEFAULT_VERTEX_PROJECT_NUMBER)
    parser.add_argument("--vertex-location", default=DEFAULT_VERTEX_LOCATION)
    parser.add_argument("--html-native-datastore-id", default=DEFAULT_HTML_NATIVE_DATASTORE_ID)
    parser.add_argument("--html-chunked-datastore-id", default=DEFAULT_HTML_CHUNKED_DATASTORE_ID)
    parser.add_argument("--reconciliation-mode", choices=["auto", "incremental", "full"], default="auto")
    parser.add_argument("--use-incremental-manifest", action="store_true")
    parser.add_argument("--html-chunk-size", type=int, default=500)
    parser.add_argument("--import-timeout", type=int, default=3600, help="Seconds to wait per Vertex import (default: 3600).")
    parser.add_argument("--no-wait", action="store_true", help="Submit Vertex imports without blocking until completion.")


def run_cloud_deployment(
    options: Sequence[str],
    steps: Sequence[str],
    source_project: str = DEFAULT_SOURCE_PROJECT,
    bq_project: str = DEFAULT_BQ_PROJECT,
    gcs_bucket: str = DEFAULT_GCS_BUCKET,
    gcs_prefix: str = DEFAULT_GCS_PREFIX,
    bq_location: str = DEFAULT_BQ_LOCATION,
    bq_source_dataset: str = DEFAULT_BQ_SOURCE_DATASET,
    bq_view_dataset: str = DEFAULT_BQ_VIEW_DATASET,
    vertex_project: str = DEFAULT_VERTEX_PROJECT,
    vertex_project_number: str = DEFAULT_VERTEX_PROJECT_NUMBER,
    vertex_location: str = DEFAULT_VERTEX_LOCATION,
    html_native_datastore_id: str = DEFAULT_HTML_NATIVE_DATASTORE_ID,
    html_chunked_datastore_id: str = DEFAULT_HTML_CHUNKED_DATASTORE_ID,
    parsed_html_dir: Optional[Path] = None,
    materialize_export_table: bool = False,
    reconciliation_mode: str = "auto",
    use_incremental_manifest: bool = False,
    html_chunk_size: int = 500,
    import_timeout_seconds: int = 3600,
    no_wait: bool = False,
    dry_run: bool = False,
) -> None:
    all_specs = build_option_specs(
        gcs_prefix=gcs_prefix,
        html_native_datastore_id=html_native_datastore_id,
        html_chunked_datastore_id=html_chunked_datastore_id,
        parsed_html_dir=parsed_html_dir,
    )
    selected = [s for s in all_specs if s.key in set(options)]

    if "upload-gcs" in steps:
        upload_to_gcs(source_project=source_project, bucket_name=gcs_bucket, specs=selected, dry_run=dry_run)

    if "setup-bq" in steps:
        setup_bigquery_authorized_views(
            bq_project=bq_project,
            bucket_name=gcs_bucket,
            bq_location=bq_location,
            source_dataset_id=bq_source_dataset,
            view_dataset_id=bq_view_dataset,
            specs=selected,
            materialize_export_table=materialize_export_table,
            dry_run=dry_run,
        )

    schema_updated = False
    if "update-schema" in steps:
        update_vertex_schemas(
            vertex_project=vertex_project,
            vertex_location=vertex_location,
            specs=selected,
            html_chunk_size=html_chunk_size,
            no_wait=no_wait,
            dry_run=dry_run,
        )
        schema_updated = True

    if "import-vertex" in steps:
        import_into_vertex_datastores(
            bq_project=bq_project,
            bucket_name=gcs_bucket,
            view_dataset_id=bq_view_dataset,
            vertex_project=vertex_project,
            vertex_location=vertex_location,
            specs=selected,
            use_materialized_table=materialize_export_table,
            reconciliation_mode=reconciliation_mode,
            use_incremental_manifest=use_incremental_manifest,
            html_chunk_size=html_chunk_size,
            import_timeout_seconds=import_timeout_seconds,
            no_wait=no_wait,
            ensure_schema=not schema_updated,
            dry_run=dry_run,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Stage 3: Deploy action=parse Option 1 (GCS) & Option 2 (BQ) to GCP.")
    parser.add_argument("--options", nargs="+", choices=["html_native", "html_chunked"], default=["html_native", "html_chunked"])
    parser.add_argument(
        "--steps",
        nargs="+",
        choices=["upload-gcs", "setup-bq", "update-schema", "import-vertex"],
        default=["upload-gcs", "setup-bq", "update-schema", "import-vertex"],
    )
    parser.add_argument("--parsed-html-dir", type=Path, default=None)
    parser.add_argument("--materialize-export-table", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    add_common_cloud_cli_args(parser)
    args = parser.parse_args()

    run_cloud_deployment(
        options=args.options,
        steps=args.steps,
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
        parsed_html_dir=args.parsed_html_dir,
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
