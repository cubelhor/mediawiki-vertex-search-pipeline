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
    DEFAULT_GCS_BUCKET,
    DEFAULT_SOURCE_PROJECT,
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
        self.assertEqual(DEFAULT_BQ_PROJECT, "prj-c9ec-data-dom-dev-ec")
        self.assertEqual(DEFAULT_BQ_LOCATION, "EU")
        self.assertEqual(DEFAULT_GCS_BUCKET, "mediawiki-data-nov-25")
        self.assertEqual(DEFAULT_BQ_SOURCE_DATASET, "aow_nov_26")
        self.assertEqual(DEFAULT_BQ_VIEW_DATASET, "wiki_vertex_authorized")
        self.assertEqual(DEFAULT_VERTEX_PROJECT, "prj-7efd-everydai-dev-4f9a")
        self.assertEqual(DEFAULT_VERTEX_PROJECT_NUMBER, "7016082038")

        ds = _step3.build_unstructured_html_datastore_config("Test HTML DS", chunk_size=500)
        self.assertEqual(ds.content_config, v1.DataStore.ContentConfig.CONTENT_REQUIRED)
        self.assertEqual(ds.document_processing_config.chunking_config.layout_based_chunking_config.chunk_size, 500)
        self.assertTrue(ds.document_processing_config.chunking_config.layout_based_chunking_config.include_ancestor_headings)
        self.assertIn("navbox", list(ds.document_processing_config.default_parsing_config.layout_parsing_config.exclude_html_classes))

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
        from google.api_core.exceptions import InvalidArgument
        from google.cloud import discoveryengine_v1 as v1

        # Case 1: Live default starter schema (keyPropertyMapping='category' without retrievable/dynamicFacetable)
        live_schema = {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "properties": {
                "title": {"type": "string", "keyPropertyMapping": "title"},
                "categories": {"type": "array", "items": {"type": "string", "keyPropertyMapping": "category"}},
            },
        }
        updated, changed = _step3.patch_schema_for_categories(live_schema)
        self.assertTrue(changed)
        cat_items = updated["properties"]["categories"]["items"]
        self.assertEqual(cat_items["keyPropertyMapping"], "category")
        # Discovery Engine forbids explicit indexable/searchable on keyPropertyMapping fields!
        self.assertNotIn("indexable", cat_items)
        self.assertNotIn("searchable", cat_items)
        self.assertTrue(cat_items["retrievable"])
        self.assertTrue(cat_items["dynamicFacetable"])
        # Other properties preserved untouched
        self.assertEqual(updated["properties"]["title"], live_schema["properties"]["title"])

        # Re-patching an already configured schema is a no-op (idempotent!)
        updated_again, changed_again = _step3.patch_schema_for_categories(updated)
        self.assertFalse(changed_again)
        self.assertEqual(updated_again, updated)

        # Case 2: Schema missing categories completely gets created cleanly without forbidden flags
        empty_updated, empty_changed = _step3.patch_schema_for_categories({"type": "object", "properties": {}})
        self.assertTrue(empty_changed)
        self.assertEqual(empty_updated["properties"]["categories"]["items"]["keyPropertyMapping"], "category")
        self.assertTrue(empty_updated["properties"]["categories"]["items"]["retrievable"])
        self.assertNotIn("indexable", empty_updated["properties"]["categories"]["items"])
        self.assertNotIn("searchable", empty_updated["properties"]["categories"]["items"])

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

        # Case 4: Graceful fallback to retrievable=true if Vertex rejects dynamicFacetable on key property
        fallback_client = MagicMock()
        fallback_op = MagicMock()
        fallback_client.get_schema.return_value = MagicMock(json_schema=json.dumps(live_schema), struct_schema=None)
        fallback_client.update_schema.side_effect = [
            InvalidArgument("Key property categories should not contain dynamicFacetable annotation."),
            fallback_op,
        ]
        with patch.object(v1, "SchemaServiceClient", return_value=fallback_client):
            did_fallback = _step3.ensure_datastore_schema(
                vertex_project=DEFAULT_VERTEX_PROJECT,
                vertex_location="eu",
                datastore_id="gemini-enterprise-wiki-html-native",
            )
        self.assertTrue(did_fallback)
        self.assertEqual(fallback_client.update_schema.call_count, 2)
        second_schema = json.loads(fallback_client.update_schema.call_args_list[1].kwargs["request"].schema.json_schema)
        self.assertTrue(second_schema["properties"]["categories"]["items"]["retrievable"])
        self.assertNotIn("dynamicFacetable", second_schema["properties"]["categories"]["items"])
        self.assertNotIn("indexable", second_schema["properties"]["categories"]["items"])
        self.assertNotIn("searchable", second_schema["properties"]["categories"]["items"])


if __name__ == "__main__":
    unittest.main()
