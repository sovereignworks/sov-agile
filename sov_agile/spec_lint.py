"""Deterministic SpecKit-lite story and specification linter."""
from __future__ import annotations

import re

REQUIRED_SECTIONS = ("goal", "acceptance criteria", "out of scope", "verification")
_SECTION_RE = re.compile(
    r"(?im)^(?:#{1,3}\s*|\*\*)(goal|acceptance criteria|out of scope|verification(?:\s*/\s*oracle)?):?(?:\*\*)?:?\s*$"
)
_BULLET_RE = re.compile(r"(?m)^\s*(?:[-*]|\d+[.)])\s+\S")
_CODE_SPAN_RE = re.compile(r"`[^`]*`")
_PLACEHOLDER_RE = re.compile(r"(?:\b(?:TBD|FIXME|XXX)\b|\bTODO\s*:)")


def _extract_sections(body: str) -> dict[str, str]:
    matches = list(_SECTION_RE.finditer(body or ""))
    sections: dict[str, str] = {}
    for idx, m in enumerate(matches):
        raw_name = m.group(1).strip().lower()
        key = "verification" if raw_name.startswith("verification") else raw_name
        start = m.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(body)
        sections[key] = body[start:end].strip()
    return sections


def lint_story_body(title: str, body: str) -> dict:
    """Lint a story title + markdown body for SpecKit-lite readiness."""
    findings: list[str] = []
    clean_title = str(title or "").strip()
    clean_body = str(body or "").strip()

    if len(clean_title) < 8:
        findings.append("title_too_short: must be at least 8 characters")
    if len(clean_title) > 140:
        findings.append("title_too_long: keep title <= 140 characters")
    if _PLACEHOLDER_RE.search(clean_title):
        findings.append("title_contains_placeholder_or_vague_phrase")

    if len(clean_body) < 40:
        findings.append("body_too_short: provide structured Goal, Acceptance Criteria, Out of Scope, and Verification")
    if len(clean_body) > 8000:
        findings.append("story_too_large: split into smaller child stories (<= 8000 chars)")

    sections = _extract_sections(clean_body)
    for req in REQUIRED_SECTIONS:
        if req not in sections or not sections[req]:
            findings.append(f"missing_section:{req.replace(' ', '_')}")

    ac_text = sections.get("acceptance criteria", "")
    ac_bullets = _BULLET_RE.findall(ac_text)
    if "acceptance criteria" in sections:
        if len(ac_bullets) < 2:
            findings.append("too_few_acceptance_criteria: require at least 2 concrete bulleted criteria")
        if len(ac_bullets) > 12:
            findings.append("too_many_acceptance_criteria: decompose story (> 12 criteria)")

    ver_text = sections.get("verification", "")
    if "verification" in sections and len(ver_text) < 15:
        findings.append("verification_too_vague: specify concrete test command, HTTP/UI check, or oracle")

    stripped_body = _CODE_SPAN_RE.sub("", clean_body)
    if _PLACEHOLDER_RE.search(stripped_body):
        findings.append("body_contains_placeholder_or_vague_phrase")

    return {
        "ok": not findings,
        "findings": findings,
        "sections_present": sorted(sections.keys()),
        "acceptance_criteria_count": len(ac_bullets),
    }
