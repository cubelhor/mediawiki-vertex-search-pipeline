"""Unit tests for the lean MediaWiki `action=parse` HTML pipeline (`wiki_utils`, `1_`–`3_`, `run_pipeline`)."""

from __future__ import annotations

import importlib
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

import run_pipeline  # noqa: E402
from wiki_utils import (  # noqa: E402
    DEFAULT_BQ_LOCATION,
    DEFAULT_BQ_PROJECT,
    DEFAULT_BQ_SOURCE_DATASET,
    DEFAULT_BQ_VIEW_DATASET,
    DEFAULT_GCP_REGION,
    DEFAULT_GCS_BUCKET,
    DEFAULT_SOURCE_PROJECT,
    DEFAULT_VERTEX_LOCATION,
    DEFAULT_VERTEX_PROJECT,
    DEFAULT_VERTEX_PROJECT_NUMBER,
    create_mediawiki_session,
    make_rfc1034_id,
    maybe_login_mediawiki,
    mw_api_request,
    mw_canonical_title_key,
    safe_child_path,
)

_step1 = importlib.import_module("1_crawl_html")
_step2 = importlib.import_module("2_chunk_html")
_step3 = importlib.import_module("3_deploy_gcp")


def _mock_resp(json_data=None, status_code: int = 200, text: str = "", headers=None):
    r = MagicMock()
    r.status_code = status_code
    r.headers = headers or {"Content-Type": "application/json; charset=utf-8"}
    r.text = text or (json.dumps(json_data) if json_data is not None else "")
    r.raise_for_status = MagicMock()
    if json_data is not None:
        r.json = MagicMock(return_value=json_data)
    else:
        r.json = MagicMock(side_effect=ValueError("Non-JSON"))
    return r


SAMPLE_HTML = """
<div class="mw-parser-output">
  <div id="toc" class="toc"><h2>Contents</h2><ul><li>A</li><li>P</li></ul></div>
  <p>Official reference page.</p>
  <h2><span class="mw-headline" id="P">P</span><span class="mw-editsection">[edit]</span></h2>
  <table class="wikitable" width="100%">
    <tbody><tr>
      <td><b><div id="PCP">PCP</div></b></td>
      <td>Public Cloud Platform (<a href="/wiki/Category:IT_and_Software">Category:IT and Software</a>)</td>
    </tr></tbody>
  </table>
  <table class="wikitable">
    <tbody>
      <tr><th>Code</th><th>Meaning</th><th>Domain</th></tr>
      <tr><td>OP</td><td>Operative Planning</td><td>Finance</td></tr>
      <tr><td>P2P</td><td>Procure to Pay</td><td>Finance</td></tr>
    </tbody>
  </table>
  <h3><a href="https://service.example.com/kb/KB001">How do I request access?</a></h3>
  <h3><span class="mw-headline" id="Sub_Notes">Sub Notes</span></h3>
  <p>Run the helper:</p>
  <pre>python run_pipeline.py --page-ids 3687</pre>
  <div class="navbox">Should be stripped!</div>
</div>
"""


class MediaWikiActionParsePipelineTests(unittest.TestCase):
    def test_auth_maxlag_sso_and_security_validators(self) -> None:
        sess = MagicMock()
        sess.trust_env = True
        sess.get.side_effect = [
            _mock_resp(
                {"error": {"code": "maxlag", "info": "7s lagged"}},
                headers={"Content-Type": "application/json", "Retry-After": "1"},
            ),
            _mock_resp({"batchcomplete": "", "query": {"pages": {}}}),
        ]
        with patch("time.sleep") as mock_sleep:
            res = mw_api_request(sess, "https://wiki.example.com/api.php", params={"action": "query"})
            self.assertIn("query", res)
            mock_sleep.assert_called_once_with(1.0)

        sess_sso = MagicMock()
        sess_sso.trust_env = True
        sess_sso.get.return_value = _mock_resp(
            json_data=None, text="<html><body>SSO Login</body></html>", headers={"Content-Type": "text/html"}
        )
        with self.assertRaisesRegex(RuntimeError, "SSO"):
            mw_api_request(sess_sso, "https://wiki.example.com/api.php", params={"action": "query"})

        sess_login = MagicMock()
        sess_login._mw_logged_in = False
        sess_login.trust_env = True
        sess_login.get.return_value = _mock_resp({"query": {"tokens": {"logintoken": "tok+\\"}}})
        sess_login.post.return_value = _mock_resp({"login": {"result": "Success"}})
        with patch.dict("os.environ", {"MEDIAWIKI_BOT_USER": "bot@sync", "MEDIAWIKI_BOT_PASSWORD": "secret"}):
            maybe_login_mediawiki(sess_login, "https://wiki.example.com/api.php")
            maybe_login_mediawiki(sess_login, "https://wiki.example.com/api.php")
        self.assertEqual(sess_login.post.call_count, 1)

        with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False) as tf:
            tf.write("# Netscape HTTP Cookie File\n")
            tf.write("wiki.example.com\tFALSE\t/\tTRUE\t0\tsession_id\tabc123\n")
            cookie_path = tf.name
        try:
            cs = create_mediawiki_session(bypass_proxy=True, cookie_file=cookie_path)
            self.assertEqual(cs.cookies.get("session_id"), "abc123")
            self.assertFalse(cs.trust_env)
        finally:
            Path(cookie_path).unlink(missing_ok=True)

        with tempfile.TemporaryDirectory() as tmp:
            p_trav = safe_child_path(Path(tmp), "../../evil.html")
            self.assertTrue(p_trav.is_relative_to(Path(tmp).resolve()))
            self.assertEqual(safe_child_path(Path(tmp), "CON.html").name, "mw_CON.html")

        self.assertEqual(make_rfc1034_id("html_chunk_100_001"), "html-chunk-100-001")
        with self.assertRaises(ValueError):
            _step3.validate_bq_identifier("bad; DROP TABLE x")

    def test_html_sanitizer_strips_active_content_and_escapes_headers(self) -> None:
        unsafe = (
            '<div onclick="alert(1)"><script>evil()</script>'
            '<iframe src="https://evil.example"></iframe>'
            '<a href="javascript:alert(1)">Bad</a>'
            '<a href="https://example.com/ok">Ok</a><p>Safe</p></div>'
        )
        doc = _step1.build_standalone_html_document(
            title='Page <img src=x onerror="x">',
            body_html=unsafe,
            aliases=["A<script>1</script>"],
            categories=["Cat & Co"],
        )
        self.assertNotIn("<script>", doc)
        self.assertNotIn("<iframe", doc)
        self.assertNotIn("onclick=", doc)
        self.assertNotIn("javascript:", doc)
        self.assertIn("&lt;img src=x onerror=&quot;x&quot;&gt;", doc)
        self.assertIn("Cat &amp; Co", doc)
        self.assertIn('href="https://example.com/ok"', doc)

    def test_redirect_discovery_avoids_generator_redirects_conflict(self) -> None:
        sess = MagicMock()
        sess.trust_env = True
        sess.get.side_effect = [
            _mock_resp({"query": {"allpages": [{"pageid": 10, "ns": 0, "title": "Acronyms"}]}}),
            _mock_resp({"query": {"redirects": [{"from": "Acronyms", "to": "Abbreviations"}]}}),
        ]
        aliases = _step1._discover_redirect_aliases(sess, "https://wiki.example.com/api.php", [(0, "Main")])
        self.assertEqual(aliases[mw_canonical_title_key("Abbreviations")], ["Acronyms"])
        for call in sess.get.call_args_list:
            params = call.kwargs.get("params") or {}
            self.assertFalse(params.get("generator") == "allpages" and "redirects" in params)

    def test_crawl_incremental_revid_cache_and_manifests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "parsed_html"
            meta_payload = {
                "query": {
                    "pages": [
                        {
                            "pageid": 3687,
                            "ns": 0,
                            "title": "Abbreviations",
                            "fullurl": "https://wiki.example.com/wiki/Abbreviations",
                            "lastrevid": 9001,
                            "touched": "2026-11-10T12:34:27Z",
                            "categories": [{"title": "Category:Abbreviations"}],
                            "revisions": [{"revid": 9001, "timestamp": "2026-11-10T12:34:27Z"}],
                            "linkshere": [{"title": "Acronyms", "redirect": True}],
                        }
                    ]
                }
            }
            sess1 = MagicMock(trust_env=True, _mw_logged_in=True, cookies=[], headers={}, verify=True)
            sess1.get.side_effect = [
                _mock_resp(meta_payload),
                _mock_resp({"parse": {"title": "Abbreviations", "pageid": 3687, "text": SAMPLE_HTML, "categories": []}}),
            ]
            m1 = _step1.crawl_parsed_html_wiki(output_dir=out_dir, page_ids=[3687], workers=1, session=sess1)
            self.assertEqual((m1["parsed_count"], m1["reused_count"]), (1, 0))
            self.assertTrue((out_dir / "pages" / "page-3687.html").is_file())
            self.assertEqual(sess1.get.call_args_list[0].kwargs["params"].get("clshow"), "!hidden")

            # Re-run with unchanged revid -> 0 action=parse calls and empty incremental manifest
            sess2 = MagicMock(trust_env=True, _mw_logged_in=True, cookies=[], headers={}, verify=True)
            sess2.get.side_effect = [_mock_resp(meta_payload)]
            m2 = _step1.crawl_parsed_html_wiki(output_dir=out_dir, page_ids=[3687], workers=1, session=sess2)
            self.assertEqual((m2["parsed_count"], m2["reused_count"], sess2.get.call_count), (0, 1, 1))
            self.assertEqual((out_dir / "metadata_incremental.jsonl").stat().st_size, 0)

    def test_html_chunker_tables_heading_links_code_fences_and_bq_schema(self) -> None:
        self.assertEqual(_step2.classify_chunk("The dataset describes the runway overview."), "conceptual")
        self.assertEqual(_step2.classify_chunk("Part number 31073 for aircraft."), "reference")
        self.assertEqual(_step2.classify_chunk("Run script to compile the code."), "operational")

        standalone = _step1.build_standalone_html_document(
            title="Abbreviations", body_html=SAMPLE_HTML, aliases=["Acronyms"], categories=["Docs"]
        )
        chunks = _step2.chunk_parsed_html_page(
            page_meta={
                "page_id": 3687,
                "ns": 0,
                "title": "Abbreviations",
                "uri": "https://wiki.example.com/wiki/Abbreviations",
                "aliases": ["Acronyms"],
                "categories": ["Docs"],
                "updated_at": "2026-11-10T12:34:27Z",
                "html_file": "page-3687.html",
            },
            html_text=standalone,
            max_tokens=450,
            min_merge_tokens=1,
        )
        combined = "\n".join(c["content"] for c in chunks)
        self.assertNotIn("Should be stripped!", combined)
        self.assertNotIn("[edit]", combined)
        self.assertIn("- **PCP**: Public Cloud Platform", combined)
        # Heading-embedded external link preserved even when bodyless!
        self.assertIn("https://service.example.com/kb/KB001", combined)

        p_chunk = next(c for c in chunks if c["section_title"] == "P")
        self.assertEqual(p_chunk["uri"], "https://wiki.example.com/wiki/Abbreviations#P")
        self.assertEqual(p_chunk["content"].count("| --- | --- | --- |"), 1)

        sub_chunk = next(c for c in chunks if c["section_title"] == "P > Sub Notes")
        self.assertEqual(sub_chunk["uri"], "https://wiki.example.com/wiki/Abbreviations#Sub_Notes")
        self.assertIn("```\npython run_pipeline.py --page-ids 3687\n```", sub_chunk["content"])

        expected_cols = {f.name for f in _step3.get_bq_schema_fields()}
        rfc_re = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
        for row in chunks:
            self.assertEqual(set(row.keys()), expected_cols)
            self.assertTrue(rfc_re.match(row["id"]))

    def test_deploy_config_defaults_zero_change_skip_and_orchestrator_dry_run(self) -> None:
        from google.cloud import discoveryengine_v1 as v1

        self.assertEqual(DEFAULT_SOURCE_PROJECT, "prj-c9ec-ing-ds-dev-ec")
        self.assertEqual(DEFAULT_GCP_REGION, "europe-west4")
        self.assertEqual(DEFAULT_BQ_PROJECT, "prj-c9ec-data-dom-dev-ec")
        self.assertEqual(DEFAULT_BQ_LOCATION, "europe-west4")
        self.assertEqual(DEFAULT_GCS_BUCKET, "aow-mediawiki-ew4-c9ec")
        self.assertEqual(DEFAULT_BQ_SOURCE_DATASET, "aow_ew4")
        self.assertEqual(DEFAULT_BQ_VIEW_DATASET, "wiki_vertex_authorized_ew4")
        self.assertEqual(DEFAULT_VERTEX_PROJECT, "prj-7efd-everydai-dev-4f9a")
        self.assertEqual(DEFAULT_VERTEX_PROJECT_NUMBER, "7016082038")
        self.assertEqual(DEFAULT_VERTEX_LOCATION, "eu")

        ds = _step3.build_unstructured_html_datastore_config("Test HTML DS")
        self.assertEqual(ds.content_config, v1.DataStore.ContentConfig.CONTENT_REQUIRED)
        self.assertEqual(ds.document_processing_config.chunking_config.layout_based_chunking_config.chunk_size, 300)
        self.assertTrue(ds.document_processing_config.chunking_config.layout_based_chunking_config.include_ancestor_headings)
        self.assertIn("navbox", list(ds.document_processing_config.default_parsing_config.layout_parsing_config.exclude_html_classes))

        cli_args = run_pipeline.build_parser().parse_args([])
        self.assertEqual(cli_args.html_chunk_size, 300)

        mock_ds_client = MagicMock()
        mock_ds_client.get_data_store.return_value = MagicMock()
        with (
            patch.object(v1, "DataStoreServiceClient", return_value=mock_ds_client),
            self.assertLogs("3_deploy_gcp", level="INFO") as cm,
        ):
            _step3.ensure_datastore(
                vertex_project=DEFAULT_VERTEX_PROJECT,
                vertex_location="eu",
                datastore_id="gemini-enterprise-wiki-html-native",
                display_name="Test HTML DS",
                is_unstructured_html=True,
            )
        self.assertTrue(any("immutable" in line and "new datastore ID" in line for line in cm.output))

        with tempfile.TemporaryDirectory() as tmp:
            parsed_dir = Path(tmp) / "parsed_html"
            (parsed_dir / "pages").mkdir(parents=True)
            standalone = _step1.build_standalone_html_document("Abbreviations", SAMPLE_HTML, ["Acronyms"], ["Docs"])
            (parsed_dir / "pages" / "page-3687.html").write_text(standalone, encoding="utf-8")
            (parsed_dir / "metadata.jsonl").write_text('{"id":"page-3687"}\n', encoding="utf-8")
            (parsed_dir / "metadata_incremental.jsonl").write_text("", encoding="utf-8")
            (parsed_dir / "pages_manifest.json").write_text(
                json.dumps(
                    {
                        "total_pages": 1,
                        "parsed_count": 1,
                        "reused_count": 0,
                        "failed_ids": [],
                        "pages": [
                            {
                                "id": "page-3687",
                                "page_id": 3687,
                                "ns": 0,
                                "title": "Abbreviations",
                                "uri": "https://wiki.example.com/wiki/Abbreviations",
                                "aliases": ["Acronyms"],
                                "categories": ["Docs"],
                                "updated_at": "2026-11-10T12:34:27Z",
                                "html_file": "page-3687.html",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )

            # Empty incremental manifest skips Vertex HTML import completely
            specs = _step3.build_option_specs(parsed_html_dir=parsed_dir)
            with patch.object(_step3, "ensure_datastore") as mock_ensure:
                _step3.import_into_vertex_datastores(
                    bq_project=DEFAULT_BQ_PROJECT,
                    bucket_name=DEFAULT_GCS_BUCKET,
                    view_dataset_id=DEFAULT_BQ_VIEW_DATASET,
                    vertex_project=DEFAULT_VERTEX_PROJECT,
                    vertex_location="eu",
                    specs=[s for s in specs if s.key == "html_native"],
                    reconciliation_mode="auto",
                    use_incremental_manifest=True,
                    dry_run=False,
                )
                mock_ensure.assert_not_called()

            # Orchestrator dry-run end-to-end
            run_pipeline.main(
                ["--skip-crawl", "--parsed-dir", str(parsed_dir), "--limit", "1", "--run-vertex-import", "--dry-run"]
            )
            self.assertTrue((parsed_dir / "chunks_bq.jsonl").is_file())

    def test_categories_schema_patch_and_idempotent_update(self) -> None:
        from google.cloud import discoveryengine_v1 as v1

        # Case 1: Live default starter schema (missing `uri` keyPropertyMapping & missing `retrievable` flags)
        live_schema = {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "properties": {
                "title": {"type": "string", "keyPropertyMapping": "title"},
                "uri": {"type": "string", "indexable": True, "searchable": True},
                "page_id": {"type": "number", "indexable": True},
                "categories": {"type": "array", "items": {"type": "string", "keyPropertyMapping": "category"}},
            },
        }
        updated, changed = _step3.patch_schema_key_properties(live_schema)
        self.assertTrue(changed)
        self.assertEqual(
            updated["properties"]["uri"],
            {"type": "string", "keyPropertyMapping": "uri", "retrievable": True},
        )
        self.assertEqual(
            updated["properties"]["title"],
            {"type": "string", "keyPropertyMapping": "title", "retrievable": True},
        )
        self.assertEqual(
            updated["properties"]["categories"]["items"],
            {"type": "string", "keyPropertyMapping": "category", "retrievable": True},
        )
        # Unrelated custom properties preserved untouched
        self.assertEqual(updated["properties"]["page_id"], live_schema["properties"]["page_id"])

        # Re-patching an already configured schema is a no-op (idempotent!)
        updated_again, changed_again = _step3.patch_schema_key_properties(updated)
        self.assertFalse(changed_again)
        self.assertEqual(updated_again, updated)

        # Case 2: Schema missing uri/title/categories completely gets created cleanly without forbidden flags
        empty_updated, empty_changed = _step3.patch_schema_for_categories({"type": "object", "properties": {}})
        self.assertTrue(empty_changed)
        self.assertEqual(
            empty_updated["properties"]["uri"],
            {"type": "string", "keyPropertyMapping": "uri", "retrievable": True},
        )
        self.assertEqual(
            empty_updated["properties"]["title"],
            {"type": "string", "keyPropertyMapping": "title", "retrievable": True},
        )
        self.assertEqual(
            empty_updated["properties"]["categories"]["items"],
            {"type": "string", "keyPropertyMapping": "category", "retrievable": True},
        )

        # Case 2b: Existing schema where another field already owns keyPropertyMapping='uri' does not duplicate it
        custom_uri_schema = {
            "type": "object",
            "properties": {
                "custom_link": {"type": "string", "keyPropertyMapping": "uri", "retrievable": True},
            },
        }
        custom_updated, _ = _step3.patch_schema_key_properties(custom_uri_schema)
        self.assertNotIn("keyPropertyMapping", custom_updated["properties"]["uri"])
        self.assertTrue(custom_updated["properties"]["uri"]["retrievable"])

        # Case 3: ensure_datastore_schema calls update_schema once, then skips when already configured
        mock_client = MagicMock()
        mock_op = MagicMock()
        mock_client.update_schema.return_value = mock_op
        mock_client.get_schema.side_effect = [
            MagicMock(json_schema=json.dumps(live_schema), struct_schema=None),
            MagicMock(json_schema=json.dumps(updated), struct_schema=None),
        ]
        with patch.object(v1, "SchemaServiceClient", return_value=mock_client):
            did_update_1 = _step3.ensure_datastore_schema(
                vertex_project=DEFAULT_VERTEX_PROJECT,
                vertex_location="eu",
                datastore_id="gemini-enterprise-wiki-html-native",
            )
            did_update_2 = _step3.ensure_datastore_schema(
                vertex_project=DEFAULT_VERTEX_PROJECT,
                vertex_location="eu",
                datastore_id="gemini-enterprise-wiki-html-native",
            )
        self.assertTrue(did_update_1)
        self.assertFalse(did_update_2)
        self.assertEqual(mock_client.update_schema.call_count, 1)
        mock_op.result.assert_called_once()

    def test_sanitizer_inlines_external_urls_with_guardrails_and_strips_chrome(self) -> None:
        import html as html_mod

        raw_html = (
            '<div class="mw-parser-output">'
            '<div class="toc"><ul><li><a href="#Overview">Overview</a></li></ul></div>'
            '<h2><span class="mw-headline" id="Support">Support</span>'
            '<span class="mw-editsection">[<a href="https://wiki.example.com/edit">edit</a>]</span></h2>'
            '<p>Open <a href="https://airbus.service-now.com/sp?id=a_sc_cat_item&amp;sys_id=123">'
            'ServiceNow Catalog Form</a> or visit '
            '<a href="//airbus.service-now.com/sp?id=kb_article&amp;sys_id=456">Protocol-Relative KB</a>.</p>'
            '<p>Manual: <a href="https://portal.airbus.corp/docs/Guide foo (bar).pdf">A350 Guide</a>.</p>'
            '<p>Relative: <a href="/wiki/Glossary">Glossary</a> and <a href="#Support">Jump</a>.</p>'
            '<p>Bare URL: <a href="https://airbus.service-now.com/sp?id=kb_article&amp;sysparm_article=KB0099999">'
            'https://airbus.service-now.com/sp?id=kb_article&amp;sysparm_article=KB0099999</a>.</p>'
            '<p>Text contains URL: <a href="https://portal.airbus.corp/app/">See https://portal.airbus.corp/app</a>.</p>'
            '<p>Bare URL with parens: <a href="https://portal.airbus.corp/docs/Spec (v1).pdf">'
            'https://portal.airbus.corp/docs/Spec (v1).pdf</a>.</p>'
            '<p>Unsafe: <a href="javascript:alert(1)">JS</a> '
            '<a href="vbscript:msgbox(1)">VBS</a> '
            '<a href="data:text/html,&lt;script&gt;x&lt;/script&gt;">DataHTML</a> '
            '<a href="data:application/octet-stream,abc">DataBin</a>.</p>'
            '<div class="ambox">Migration notice: use <a href="https://portal.airbus.corp/new">New Tool</a>.</div>'
            '<div class="navbox"><div class="navbox-inner">'
            '<a href="https://navbox.example.com/noise">Nav Link</a></div></div>'
            '<div class="catlinks">Category footer</div>'
            '<div class="noprint">Print toolbar</div>'
            '</div>'
        )
        sanitized = _step1.sanitize_rendered_html(raw_html)

        # (1) External ServiceNow URL with query params is inlined right after </a> without double-escaping &amp;
        expected_sn_span = (
            '<span class="vertex-inline-url"> — '
            'https://airbus.service-now.com/sp?id=a_sc_cat_item&amp;sys_id=123</span>'
        )
        self.assertIn(f"ServiceNow Catalog Form</a>{expected_sn_span}", sanitized)
        self.assertNotIn("&amp;amp;", sanitized)
        self.assertEqual(
            html_mod.unescape(expected_sn_span),
            '<span class="vertex-inline-url"> — https://airbus.service-now.com/sp?id=a_sc_cat_item&sys_id=123</span>',
        )

        # (2) Protocol-relative //host/... normalizes to https://host/...
        self.assertIn(
            'Protocol-Relative KB</a>'
            '<span class="vertex-inline-url"> — '
            'https://airbus.service-now.com/sp?id=kb_article&amp;sys_id=456</span>',
            sanitized,
        )

        # (3) Spaces and parentheses in URLs are percent-encoded (%20, %28, %29)
        self.assertIn(
            'A350 Guide</a>'
            '<span class="vertex-inline-url"> — '
            'https://portal.airbus.corp/docs/Guide%20foo%20%28bar%29.pdf</span>',
            sanitized,
        )

        # (4) Relative /wiki/..., #anchor, dangerous URIs, and bare-URL link text are not inlined/duplicated
        self.assertNotIn('<span class="vertex-inline-url"> — /wiki/Glossary</span>', sanitized)
        self.assertNotIn('<span class="vertex-inline-url"> — #Support</span>', sanitized)
        self.assertEqual(sanitized.count("KB0099999"), 2)  # once in href, once in visible link text (no inline span)
        self.assertNotIn('<span class="vertex-inline-url"> — https://portal.airbus.corp/app/</span>', sanitized)
        self.assertNotIn('Spec%20%28v1%29.pdf</span>', sanitized)
        self.assertNotIn("javascript:", sanitized)
        self.assertNotIn("vbscript:", sanitized)
        self.assertNotIn("data:text/html", sanitized)
        self.assertNotIn("data:application/octet-stream", sanitized)

        # Non-content chrome classes are stripped (including nested divs/links), while ambox callouts survive
        self.assertNotIn("navbox.example.com", sanitized)
        self.assertNotIn("wiki.example.com/edit", sanitized)
        self.assertNotIn("Category footer", sanitized)
        self.assertNotIn("Print toolbar", sanitized)
        self.assertIn(
            'New Tool</a><span class="vertex-inline-url"> — https://portal.airbus.corp/new</span>',
            sanitized,
        )
        # Re-sanitizing already-sanitized HTML (or upgrading legacy `(URL)` spans) is idempotent
        self.assertEqual(_step1.sanitize_rendered_html(sanitized), sanitized)

    def test_chunk_html_skips_vertex_inline_url_without_duplicating_links(self) -> None:
        raw_html = (
            '<div class="mw-parser-output">'
            '<h2><span class="mw-headline" id="Access">Access</span></h2>'
            '<h3><a href="https://airbus.service-now.com/kb/KB0055555">Request Access KB</a></h3>'
            '<p>Use <a href="https://airbus.service-now.com/sp?id=kb_article&amp;sysparm_article=KB0012345">'
            'ServiceNow Reset KB</a> and <a href="/wiki/Glossary">Glossary</a>.</p>'
            '<table class="wikitable"><tbody>'
            '<tr><th>Tool</th><th>Portal</th></tr>'
            '<tr><td>Giseh</td><td><a href="https://portal.airbus.corp/giseh">Giseh v2</a></td></tr>'
            '</tbody></table>'
            '</div>'
        )
        standalone = _step1.build_standalone_html_document(
            title="IT Support", body_html=raw_html, aliases=[], categories=["IT"]
        )
        # Verify Stage 1 injected spans for all 3 external links
        self.assertEqual(standalone.count('class="vertex-inline-url"'), 3)

        chunks = _step2.chunk_parsed_html_page(
            page_meta={
                "page_id": 4242,
                "ns": 0,
                "title": "IT Support",
                "uri": "https://wiki.example.com/wiki/IT_Support",
                "aliases": [],
                "categories": ["IT"],
                "updated_at": "2026-12-09T09:00:00Z",
                "html_file": "page-4242.html",
            },
            html_text=standalone,
            max_tokens=450,
            min_merge_tokens=1,
        )
        combined = "\n".join(c["content"] for c in chunks)

        # Option 2 keeps each external URL exactly once (never duplicated from vertex-inline-url span)
        self.assertEqual(combined.count("https://airbus.service-now.com/kb/KB0055555"), 1)
        self.assertEqual(
            combined.count("https://airbus.service-now.com/sp?id=kb_article&sysparm_article=KB0012345"),
            1,
        )
        self.assertEqual(combined.count("https://portal.airbus.corp/giseh"), 1)
        self.assertIn("ServiceNow Reset KB (https://airbus.service-now.com/sp?id=kb_article&sysparm_article=KB0012345)", combined)
        self.assertNotIn("/wiki/Glossary", combined)

    def test_transient_parse_failure_fallback_deleted_cleanup_and_failure_guard(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "parsed_html"
            page1_v1 = {
                "page_id": 3687,
                "ns": 0,
                "title": "Abbreviations",
                "uri": "https://wiki.example.com/wiki/Abbreviations",
                "revid": 9001,
                "updated_at": "2026-12-01T10:00:00Z",
                "categories": ["Docs"],
                "aliases": [],
            }
            page2_v1 = {
                "page_id": 8159,
                "ns": 0,
                "title": "Obsolete Page",
                "uri": "https://wiki.example.com/wiki/Obsolete_Page",
                "revid": 5001,
                "updated_at": "2026-12-01T10:00:00Z",
                "categories": ["Docs"],
                "aliases": [],
            }
            sess1 = MagicMock(trust_env=True, _mw_logged_in=True, cookies=[], headers={}, verify=True)
            sess1.get.side_effect = [
                _mock_resp({"parse": {"title": "Abbreviations", "pageid": 3687, "text": "<p>V1 content</p>", "categories": []}}),
                _mock_resp({"parse": {"title": "Obsolete Page", "pageid": 8159, "text": "<p>Old content</p>", "categories": []}}),
            ]
            with patch.object(_step1, "discover_pages_metadata", return_value=[dict(page1_v1), dict(page2_v1)]):
                m1 = _step1.crawl_parsed_html_wiki(output_dir=out_dir, workers=1, session=sess1)
            self.assertEqual(m1["total_pages"], 2)
            self.assertTrue((out_dir / "pages" / "page-8159.html").is_file())

            # Run 2: page 3687 bumped to revid 9002 but action=parse fails transiently; page 8159 is deleted on wiki
            page1_v2 = {**page1_v1, "revid": 9002}
            sess2 = MagicMock(trust_env=True, _mw_logged_in=True, cookies=[], headers={}, verify=True)
            sess2.get.side_effect = RuntimeError("HTTP 503 Service Unavailable")
            with patch.object(_step1, "discover_pages_metadata", return_value=[dict(page1_v2)]):
                m2 = _step1.crawl_parsed_html_wiki(output_dir=out_dir, workers=1, session=sess2)

            # 3687 is recovered from cached HTML with old revid=9001 (so next run retries), NOT deleted
            self.assertEqual(m2["total_pages"], 1)
            self.assertEqual(m2["failed_ids"], [3687])
            self.assertEqual(m2["fallback_reused_ids"], [3687])
            self.assertEqual(m2["changed_ids"], [])
            self.assertEqual(m2["deleted_ids"], [8159])
            self.assertEqual(m2["pages"][0]["revid"], 9001)
            self.assertFalse((out_dir / "pages" / "page-8159.html").exists())
            self.assertTrue((out_dir / "pages" / "page-3687.html").is_file())
            self.assertEqual((out_dir / "metadata_incremental.jsonl").stat().st_size, 0)
            self.assertIn("page-3687", (out_dir / "metadata.jsonl").read_text(encoding="utf-8"))

            # Drop-guard aborts when failure ratio exceeds max_failure_ratio (1/1 = 100% > 5%)
            with self.assertRaisesRegex(RuntimeError, "max_failure_ratio"):
                run_pipeline.verify_outputs(
                    parsed_dir=out_dir,
                    selected_options=["html_native"],
                    min_page_floor=1,
                    is_partial_test=True,
                    max_failure_ratio=0.05,
                )

            # Drop-guard passes when failure ratio is within threshold
            metrics = run_pipeline.verify_outputs(
                parsed_dir=out_dir,
                selected_options=["html_native"],
                min_page_floor=1,
                is_partial_test=True,
                max_failure_ratio=1.0,
            )
            self.assertEqual(metrics["fallback_reused_count"], 1)
            self.assertEqual(metrics["failed_count"], 1)

    def test_gcs_cache_restore_and_incremental_upload_with_deleted_blobs(self) -> None:
        from google.api_core.exceptions import NotFound

        store: dict[str, bytes] = {}
        uploaded_blobs: list[str] = []
        deleted_blobs: list[str] = []

        class _FakeBlob:
            def __init__(self, name: str) -> None:
                self.name = name

            def download_as_bytes(self) -> bytes:
                if self.name not in store:
                    raise NotFound(self.name)
                return store[self.name]

            def upload_from_filename(self, filename: str, content_type: str = "") -> None:
                store[self.name] = Path(filename).read_bytes()
                uploaded_blobs.append(self.name)

            def delete(self) -> None:
                if self.name not in store:
                    raise NotFound(self.name)
                del store[self.name]
                deleted_blobs.append(self.name)

        fake_bucket = MagicMock()
        fake_bucket.blob.side_effect = _FakeBlob
        fake_client = MagicMock()
        fake_client.bucket.return_value = fake_bucket

        with tempfile.TemporaryDirectory() as tmp:
            # Cold GCS (no remote manifest yet) -> clean no-op
            empty_dir = Path(tmp) / "cold"
            res_cold = _step3.restore_cache_from_gcs(
                source_project=DEFAULT_SOURCE_PROJECT,
                bucket_name=DEFAULT_GCS_BUCKET,
                parsed_html_dir=empty_dir,
                storage_client=fake_client,
            )
            self.assertFalse(res_cold["manifest_restored"])

            # Populate remote GCS with 2 cached pages + pages_manifest.json
            remote_manifest = {
                "total_pages": 2,
                "pages": [
                    {"id": "page-3687", "page_id": 3687, "revid": 9001, "html_file": "page-3687.html"},
                    {"id": "page-8159", "page_id": 8159, "revid": 5001, "html_file": "page-8159.html"},
                ],
            }
            store["option1_html/pages_manifest.json"] = json.dumps(remote_manifest).encode("utf-8")
            store["option1_html/pages/page-3687.html"] = b"<html>3687</html>"
            store["option1_html/pages/page-8159.html"] = b"<html>8159</html>"

            # Restore into fresh stateless directory
            stateless_dir = Path(tmp) / "stateless"
            res1 = _step3.restore_cache_from_gcs(
                source_project=DEFAULT_SOURCE_PROJECT,
                bucket_name=DEFAULT_GCS_BUCKET,
                parsed_html_dir=stateless_dir,
                storage_client=fake_client,
            )
            self.assertTrue(res1["manifest_restored"])
            self.assertEqual((res1["pages_downloaded"], res1["pages_already_local"]), (2, 0))
            self.assertEqual((stateless_dir / "pages" / "page-3687.html").read_bytes(), b"<html>3687</html>")

            # Second restore skips already-local files
            res2 = _step3.restore_cache_from_gcs(
                source_project=DEFAULT_SOURCE_PROJECT,
                bucket_name=DEFAULT_GCS_BUCKET,
                parsed_html_dir=stateless_dir,
                storage_client=fake_client,
            )
            self.assertEqual((res2["pages_downloaded"], res2["pages_already_local"]), (0, 2))

            # Incremental GCS upload: only changed page 9000 uploaded; deleted page 8159 removed; unchanged 3687 skipped
            (stateless_dir / "pages" / "page-9000.html").write_bytes(b"<html>9000</html>")
            (stateless_dir / "metadata.jsonl").write_text('{"id":"page-3687"}\n{"id":"page-9000"}\n', encoding="utf-8")
            (stateless_dir / "metadata_incremental.jsonl").write_text('{"id":"page-9000"}\n', encoding="utf-8")
            (stateless_dir / "pages_manifest.json").write_text(
                json.dumps(
                    {
                        "total_pages": 2,
                        "changed_ids": [9000],
                        "deleted_ids": [8159, 7777],
                        "pages": [
                            {"id": "page-3687", "page_id": 3687, "html_file": "page-3687.html"},
                            {"id": "page-9000", "page_id": 9000, "html_file": "page-9000.html"},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            specs = [s for s in _step3.build_option_specs(parsed_html_dir=stateless_dir) if s.key == "html_native"]
            _step3.upload_to_gcs(
                source_project=DEFAULT_SOURCE_PROJECT,
                bucket_name=DEFAULT_GCS_BUCKET,
                specs=specs,
                use_incremental_manifest=True,
                storage_client=fake_client,
            )
            self.assertIn("option1_html/pages/page-9000.html", uploaded_blobs)
            self.assertNotIn("option1_html/pages/page-3687.html", uploaded_blobs)
            self.assertIn("option1_html/pages_manifest.json", uploaded_blobs)
            self.assertIn("option1_html/metadata.jsonl", uploaded_blobs)
            self.assertIn("option1_html/metadata_incremental.jsonl", uploaded_blobs)
            self.assertEqual(deleted_blobs, ["option1_html/pages/page-8159.html"])
            self.assertNotIn("option1_html/pages/page-8159.html", store)

    def test_vertex_incremental_deletes_removed_docs_even_when_zero_edits(self) -> None:
        from google.api_core.exceptions import NotFound
        from google.cloud import discoveryengine_v1 as v1

        with tempfile.TemporaryDirectory() as tmp:
            parsed_dir = Path(tmp) / "parsed_html"
            (parsed_dir / "pages").mkdir(parents=True)
            (parsed_dir / "metadata.jsonl").write_text('{"id":"page-3687"}\n', encoding="utf-8")
            (parsed_dir / "metadata_incremental.jsonl").write_text("", encoding="utf-8")
            (parsed_dir / "pages_manifest.json").write_text(
                json.dumps({"total_pages": 1, "changed_ids": [], "deleted_ids": [8159, 9999], "pages": []}),
                encoding="utf-8",
            )
            specs = [s for s in _step3.build_option_specs(parsed_html_dir=parsed_dir) if s.key == "html_native"]

            mock_doc_client = MagicMock()
            mock_doc_client.document_path.side_effect = (
                lambda project, location, data_store, branch, document: (
                    f"projects/{project}/locations/{location}/collections/default_collection/"
                    f"dataStores/{data_store}/branches/{branch}/documents/{document}"
                )
            )
            mock_doc_client.delete_document.side_effect = [None, NotFound("already deleted")]

            with (
                patch.object(_step3, "ensure_datastore") as mock_ensure,
                patch.object(_step3, "ensure_datastore_schema"),
                patch.object(v1, "DocumentServiceClient", return_value=mock_doc_client),
            ):
                _step3.import_into_vertex_datastores(
                    bq_project=DEFAULT_BQ_PROJECT,
                    bucket_name=DEFAULT_GCS_BUCKET,
                    view_dataset_id=DEFAULT_BQ_VIEW_DATASET,
                    vertex_project=DEFAULT_VERTEX_PROJECT,
                    vertex_location="eu",
                    specs=specs,
                    reconciliation_mode="auto",
                    use_incremental_manifest=True,
                    dry_run=False,
                )

            mock_ensure.assert_called_once()
            self.assertEqual(mock_doc_client.delete_document.call_count, 2)
            mock_doc_client.import_documents.assert_not_called()

            # Now simulate 1 edited page + 1 deleted page -> both delete_document and import_documents fire
            (parsed_dir / "metadata_incremental.jsonl").write_text('{"id":"page-3687"}\n', encoding="utf-8")
            (parsed_dir / "pages_manifest.json").write_text(
                json.dumps({"total_pages": 1, "changed_ids": [3687], "deleted_ids": [8159], "pages": []}),
                encoding="utf-8",
            )
            mock_doc_client2 = MagicMock()
            mock_doc_client2.document_path.side_effect = mock_doc_client.document_path.side_effect
            mock_doc_client2.branch_path.return_value = "projects/p/locations/eu/collections/default_collection/dataStores/ds/branches/0"
            mock_op = MagicMock()
            mock_doc_client2.import_documents.return_value = mock_op

            with (
                patch.object(_step3, "ensure_datastore"),
                patch.object(_step3, "ensure_datastore_schema"),
                patch.object(v1, "DocumentServiceClient", return_value=mock_doc_client2),
            ):
                _step3.import_into_vertex_datastores(
                    bq_project=DEFAULT_BQ_PROJECT,
                    bucket_name=DEFAULT_GCS_BUCKET,
                    view_dataset_id=DEFAULT_BQ_VIEW_DATASET,
                    vertex_project=DEFAULT_VERTEX_PROJECT,
                    vertex_location="eu",
                    specs=specs,
                    reconciliation_mode="auto",
                    use_incremental_manifest=True,
                    no_wait=True,
                    dry_run=False,
                )

            mock_doc_client2.delete_document.assert_called_once()
            mock_doc_client2.import_documents.assert_called_once()


if __name__ == "__main__":
    unittest.main()
