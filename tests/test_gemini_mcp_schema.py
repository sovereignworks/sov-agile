"""Deterministic tests ensuring sov-agile emitted MCP schemas define Gemini-compatible array items."""
from __future__ import annotations

import unittest

from sov_agile import mcp_http, server


def _is_array_type(raw_type: object) -> bool:
    if raw_type == "array":
        return True
    return isinstance(raw_type, list) and "array" in raw_type


class TestGeminiMcpSchemaCompatibility(unittest.TestCase):
    def test_tool_catalog_all_array_properties_define_string_items(self) -> None:
        catalog = server.tool_catalog()
        self.assertGreater(len(catalog), 0)
        seen_arrays: dict[str, dict] = {}
        for tool in catalog:
            props = (tool.get("inputSchema") or {}).get("properties") or {}
            for pname, pspec in props.items():
                if _is_array_type(pspec.get("type")):
                    seen_arrays[f"{tool['name']}.{pname}"] = pspec
                    self.assertIn("items", pspec, f"missing items on {tool['name']}.{pname}")
                    self.assertEqual(pspec["items"], {"type": "string"})
        expected = {
            "create_story.labels",
            "update_story.labels",
            "create_story.depends_on",
            "update_story.depends_on",
            "rank_stories.ordered_story_ids",
            "plan_sprint.story_ids",
            "record_delivery.evidence_ids",
            "record_review_verdict.findings",
            "create_planning_item.related_refs",
            "update_planning_item.related_refs",
        }
        self.assertEqual(set(seen_arrays.keys()), expected)

    def test_scoped_and_v1_mcp_tool_lists_preserve_scopes_and_array_items(self) -> None:
        for scope in server.SCOPE_OPS:
            for authenticated in (True, False):
                for tools in (
                    mcp_http.scoped_tool_catalog(scope, authenticated=authenticated),
                    mcp_http.v1_tools_for_scope(scope, authenticated=authenticated),
                ):
                    for tool in tools:
                        props = (tool.get("inputSchema") or {}).get("properties") or {}
                        for pname, pspec in props.items():
                            if _is_array_type(pspec.get("type")):
                                self.assertEqual(
                                    pspec.get("items"),
                                    {"type": "string"},
                                    f"scope={scope} auth={authenticated} {tool['name']}.{pname}",
                                )
        factory_names = {t["name"] for t in mcp_http.scoped_tool_catalog("factory", authenticated=True)}
        self.assertIn("record_delivery", factory_names)
        self.assertIn("record_review_verdict", factory_names)
        self.assertNotIn("create_story", factory_names)
        self.assertNotIn("sign_approval", factory_names)

    def test_runtime_validation_preserved_for_array_arguments(self) -> None:
        by_name = {t["name"]: (t.get("inputSchema") or {}).get("properties") or {} for t in server.tool_catalog()}
        for tool_name, param_name in (("record_delivery", "evidence_ids"), ("record_review_verdict", "findings")):
            self.assertEqual(
                by_name[tool_name][param_name].get("items"),
                {"type": "string"},
                f"advertised schema for {tool_name}.{param_name} must match runtime string-array validation",
            )
        server._validate_args("record_delivery", {
            "story_id": "s1", "repo": "r", "commit_sha": "a" * 40, "environment": "local",
            "evidence_ids": ["e1", "e2"],
        })
        server._validate_args("record_review_verdict", {
            "review_id": "rv1", "reviewer_id": "sovworks-review", "verdict": "approved", "summary": "ok", "findings": ["f1"],
        })
        with self.assertRaises(ValueError):
            server._validate_args("record_delivery", {
                "story_id": "s1", "repo": "r", "commit_sha": "a" * 40, "environment": "local",
                "evidence_ids": [123],
            })
        with self.assertRaises(ValueError):
            server._validate_args("record_review_verdict", {
                "review_id": "rv1", "reviewer_id": "sovworks-review", "verdict": "approved", "summary": "ok",
                "findings": "not-a-list",
            })


if __name__ == "__main__":
    unittest.main()
