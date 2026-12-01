"""Unit tests for 6_evaluate_datastores.py (fully offline, synthetic fixtures only)."""

from __future__ import annotations

import csv
import importlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

_eval = importlib.import_module("6_evaluate_datastores")


class EvaluateDatastoresTests(unittest.TestCase):
    def test_load_golden_dataset_tsv_and_negative_detection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tsv = Path(tmp) / "golden.tsv"
            tsv.write_text(
                "ID\tType\tQuestion\tExpected Source URL\tExpected Page ID\tExpected Ground-Truth Answer\tRequired Facts\tNotes\n"
                "Q01\tTargeted\tWhat does XYZ stand for?\thttps://wiki.example.com/wiki/Glossary#X\t101\tExtra Yellow Zebra\tExtra Yellow Zebra\tSME provided\n"
                "Q02\tNegative (Unanswerable)\tWhat is the policy for Mars rockets?\tNone\t\tUnanswerable - not in wiki\t\tAI generated\n",
                encoding="utf-8",
            )
            queries = _eval.load_golden_dataset(tsv)
            self.assertEqual(len(queries), 2)
            self.assertEqual(queries[0].expected_page_id, 101)
            self.assertEqual(queries[0].required_facts, ["Extra Yellow Zebra"])
            self.assertFalse(queries[0].is_negative)
            self.assertTrue(queries[1].is_negative)
            self.assertEqual(queries[1].expected_url, "")

    def test_key_fact_matching_and_refusal_detection(self) -> None:
        score, missing = _eval.score_key_facts(
            "Use Panel 100A in Zone 42 with the percent symbol.",
            ["100A", "42", "%||percent", "MissingToken"],
        )
        self.assertEqual(score, 0.75)
        self.assertEqual(missing, ["MissingToken"])

        self.assertTrue(_eval.is_clean_refusal("Based on the provided sources, there is no mention of this topic.", []))
        self.assertTrue(_eval.is_clean_refusal("Some fallback text", ["NO_RELEVANT_CONTENT"]))
        self.assertFalse(_eval.is_clean_refusal("Mars rockets require 500 bar of fuel pressure.", []))

    def test_page_deduplication_and_two_stage_scoring_for_chunks_and_documents(self) -> None:
        query = _eval.GoldenQuery(
            query_id="Q01",
            query_type="Targeted",
            question="What does XYZ stand for?",
            expected_url="https://wiki.example.com/wiki/Glossary#X",
            expected_page_id=101,
            expected_answer="Extra Yellow Zebra",
            required_facts=["Extra Yellow Zebra"],
            notes="SME provided",
            is_negative=False,
        )

        # Simulate a chunked BigQuery datastore returning 2 chunks of page 200 BEFORE page 101!
        # Normalized by page_id, page 101 MUST be Rank 2 (not Rank 3!).
        search_client = MagicMock()
        search_client.search.return_value = SimpleNamespace(
            results=[
                SimpleNamespace(
                    id="html-chunk-200-001",
                    chunk=None,
                    document=SimpleNamespace(
                        id="html-chunk-200-001",
                        struct_data={"page_id": 200, "page_title": "Other Page", "uri": "https://wiki.example.com/wiki/Other#A", "content": "other 1"},
                        derived_struct_data={},
                    ),
                ),
                SimpleNamespace(
                    id="html-chunk-200-002",
                    chunk=None,
                    document=SimpleNamespace(
                        id="html-chunk-200-002",
                        struct_data={"page_id": 200, "page_title": "Other Page", "uri": "https://wiki.example.com/wiki/Other#B", "content": "other 2"},
                        derived_struct_data={},
                    ),
                ),
                SimpleNamespace(
                    id="html-chunk-101-009",
                    chunk=None,
                    document=SimpleNamespace(
                        id="html-chunk-101-009",
                        struct_data={"page_id": 101, "page_title": "Glossary", "uri": "https://wiki.example.com/wiki/Glossary#X", "content": "XYZ: Extra Yellow Zebra"},
                        derived_struct_data={},
                    ),
                ),
            ],
            summary=None,
        )

        conv_client = MagicMock()
        conv_client.answer_query.return_value = SimpleNamespace(
            answer=SimpleNamespace(
                answer_text="XYZ stands for Extra Yellow Zebra.",
                grounding_score=0.95,
                answer_skipped_reasons=[],
                references=[
                    SimpleNamespace(
                        chunk_info=None,
                        unstructured_document_info=None,
                        structured_document_info=SimpleNamespace(
                            document="projects/p/locations/eu/collections/default_collection/dataStores/ds/branches/0/documents/html-chunk-101-009",
                            struct_data={"page_id": 101, "uri": "https://wiki.example.com/wiki/Glossary#X"},
                            uri="",
                        ),
                    )
                ],
            )
        )

        target = _eval.ResolvedTarget(
            label="opt2-html-chunked",
            datastore_id="ds-opt2",
            engine_id="eng-opt2",
            is_unstructured=False,
        )
        res = _eval.evaluate_single_query_on_target(
            project_id="prj-demo-12345",
            location="eu",
            target=target,
            query=query,
            search_client=search_client,
            conv_client=conv_client,
        )
        self.assertEqual(res.retrieval_rank, 2)  # Page 200 deduplicated -> Page 101 is Rank 2!
        self.assertTrue(res.citation_hit)
        self.assertEqual(res.key_fact_score, 1.0)
        self.assertEqual(res.grounding_score, 0.95)
        self.assertEqual(res.answer_mode, "answer_query")

    def test_reference_extraction_across_unstructured_chunk_info(self) -> None:
        refs = [
            SimpleNamespace(
                chunk_info=SimpleNamespace(
                    chunk="projects/p/locations/eu/collections/default_collection/dataStores/ds/branches/0/documents/page-3687/chunks/c1",
                    document_metadata=SimpleNamespace(
                        uri="gs://bucket/pages/page-3687.html",
                        struct_data={"page_id": 3687, "uri": "https://wiki.example.com/wiki/Abbreviations"},
                    ),
                ),
                unstructured_document_info=None,
                structured_document_info=None,
            )
        ]
        pids, urls = _eval.extract_reference_identities(refs)
        self.assertEqual(pids, [3687])
        self.assertEqual(urls, ["https://wiki.example.com/wiki/abbreviations"])

    def test_aggregates_disagreements_reports_and_security_validators(self) -> None:
        q1 = _eval.GoldenQuery("Q01", "Targeted", "Q1?", "https://wiki.example.com/wiki/A", 1, "Alpha", ["Alpha"], "SME provided", False)
        q2 = _eval.GoldenQuery("Q02", "Negative", "Q2?", "", None, "Unanswerable", [], "AI generated", True)

        t1 = _eval.ResolvedTarget("html-native", "ds-1", "eng-1", True)
        t2 = _eval.ResolvedTarget("html-chunked", "ds-2", "eng-2", False)

        results = {
            "html-native": [
                _eval.QueryTargetResult("Q01", "html-native", retrieval_rank=1, citation_hit=True, key_fact_score=1.0, answer_text="Alpha", answer_latency_ms=420.0),
                _eval.QueryTargetResult("Q02", "html-native", refusal_pass=True, answer_text="No mention in sources.", answer_latency_ms=310.0),
            ],
            "html-chunked": [
                _eval.QueryTargetResult("Q01", "html-chunked", retrieval_rank=6, citation_hit=False, key_fact_score=0.0, answer_text="Wrong", answer_latency_ms=250.0),
                _eval.QueryTargetResult("Q02", "html-chunked", refusal_pass=True, answer_text="Not mentioned.", answer_latency_ms=220.0),
            ],
        }
        dis = _eval.detect_disagreements([q1, q2], results)
        self.assertIn("Q01", dis)
        self.assertNotIn("Q02", dis)

        with tempfile.TemporaryDirectory() as tmp:
            md_p, csv_p, json_p = _eval.write_evaluation_reports(Path(tmp), [q1, q2], [t1, t2], results)
            self.assertTrue(md_p.is_file() and csv_p.is_file() and json_p.is_file())
            md_text = md_p.read_text(encoding="utf-8")
            self.assertIn("100.0%", md_text)
            self.assertIn("Q01", md_text)
            with csv_p.open("r", encoding="utf-8") as fh:
                rows = list(csv.DictReader(fh))
            self.assertEqual(len(rows), 2)
            self.assertTrue(rows[0]["Disagreement"])

        comp, grd, rat = _eval.parse_judge_json('```json\n{"completeness": 0.5, "groundedness": 1.0, "rationale": "Partial"}\n```')
        self.assertEqual((comp, grd, rat), (0.5, 1.0, "Partial"))

        with self.assertRaises(ValueError):
            _eval.validate_gcp_project("bad/project?x=1")
        with self.assertRaises(ValueError):
            _eval.validate_model_id("../evil")

    def test_resolve_targets_filters_to_requested_datastores_and_matches_display_name(self) -> None:
        from google.cloud import discoveryengine_v1 as v1

        eng_client = MagicMock()
        eng_client.list_engines.return_value = [
            SimpleNamespace(name="projects/p/locations/eu/collections/default_collection/engines/unrelated-app-99", display_name="Unrelated HR App", data_store_ids=["other-hr-ds"]),
            SimpleNamespace(name="projects/p/locations/eu/collections/default_collection/engines/multi-ds-app", display_name="Combined App", data_store_ids=["gemini-enterprise-wiki-html-native", "other-hr-ds"]),
            SimpleNamespace(name="projects/p/locations/eu/collections/default_collection/engines/other-test-app", display_name="Someone Elses Test", data_store_ids=["gemini-enterprise-wiki-html-native"]),
            SimpleNamespace(name="projects/p/locations/eu/collections/default_collection/engines/ge-html-raw-aow_1234", display_name="GE-html-raw-AOW", data_store_ids=["gemini-enterprise-wiki-html-native"]),
            SimpleNamespace(name="projects/p/locations/eu/collections/default_collection/engines/ge-html-proc_5678", display_name="GE-html-processed-AOW", data_store_ids=["gemini-enterprise-wiki-html-chunked"]),
        ]
        ds_client = MagicMock()
        ds_client.get_data_store.side_effect = [
            SimpleNamespace(content_config=v1.DataStore.ContentConfig.CONTENT_REQUIRED),
            SimpleNamespace(content_config=v1.DataStore.ContentConfig.NO_CONTENT),
        ]

        resolved = _eval.resolve_targets(
            project_id="prj-demo-12345",
            location="eu",
            target_specs=[
                "GE-html-raw-AOW=gemini-enterprise-wiki-html-native",
                "GE-html-processed-AOW=gemini-enterprise-wiki-html-chunked",
            ],
            dry_run=False,
            engine_client=eng_client,
            datastore_client=ds_client,
        )
        self.assertEqual(len(resolved), 2)
        self.assertEqual(resolved[0].engine_id, "ge-html-raw-aow_1234")
        self.assertTrue(resolved[0].is_unstructured)
        self.assertEqual(resolved[1].engine_id, "ge-html-proc_5678")
        self.assertFalse(resolved[1].is_unstructured)


if __name__ == "__main__":
    unittest.main()
