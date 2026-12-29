"""Judge that every IR node kind starts its fingerprint with a tag of its own."""

from __future__ import annotations

import re
from collections import defaultdict
from pathlib import Path

IR_SOURCE = Path(__file__).parents[1] / "pkg" / "ir" / "src"
NODE_ENUMS = ("ExprNode", "RelNode", "StmtNode")
MATCHES = {
    "ExprNode": "store.expr_at(id)",
    "RelNode": "store.rel_at(id)",
    "StmtNode": "store.stmt_at(stmt_id)",
}
UNTAGGED = {"ExprNode.Group"}


def _enum_variants(source: str, name: str) -> list[str]:
    """Lists the variants of one public enum.

    Args:
        source: Text of nodes.blood.
        name: Enum name.
    """
    body = source.split(f"pub enum {name} {{", 1)[1].split("\n}", 1)[0]
    return re.findall(r"^    ([A-Z]\w*)", body, re.MULTILINE)


def _leading_tags(body: str, variant: str) -> set[int]:
    """Returns the tags that one match arm can write first.

    Args:
        body: Text of the match over one node enum.
        variant: Variant name.
    """
    arm = re.search(
        rf"^ *(?:\.\w+[^\n]*\| )?\.{variant}\b[^\n]*=> \{{(.*?)(?=^ *\.[A-Z]\w*[^\n]*=> \{{|\Z)",
        body,
        re.MULTILINE | re.DOTALL,
    )
    assert arm, f"{variant} has no fingerprint arm"
    first = re.search(r"append_u32_le\(mut out, (.*)\)", arm.group(1))
    if first is None:
        return set()
    return {int(number) for number in re.findall(r"\b\d+\b", first.group(1))}


def _shared_tags(nodes: str, fingerprint: str) -> dict[int, list[str]]:
    """Finds the tags that several node kinds can write first.

    Args:
        nodes: Text of nodes.blood.
        fingerprint: Text of fingerprint.blood.
    """
    owners: dict[int, set[str]] = defaultdict(set)
    for enum in NODE_ENUMS:
        body = fingerprint.split(MATCHES[enum], 1)[1]
        for variant in _enum_variants(nodes, enum):
            kind = f"{enum}.{variant}"
            tags = _leading_tags(body, variant)
            assert bool(tags) != (kind in UNTAGGED), kind
            for tag in tags:
                owners[tag].add(kind)

    return {tag: sorted(kinds) for tag, kinds in owners.items() if len(kinds) > 1}


def test_node_kinds_never_share_a_fingerprint_tag() -> None:
    """Verifies that no two node kinds can write the same first tag."""
    nodes = (IR_SOURCE / "nodes.blood").read_text(encoding="utf-8")
    fingerprint = (IR_SOURCE / "fingerprint.blood").read_text(encoding="utf-8")
    assert _shared_tags(nodes, fingerprint) == {}

    reused = fingerprint.replace("if lateral { 119 }", "if lateral { 118 }")
    assert reused != fingerprint
    assert _shared_tags(nodes, reused) == {
        118: ["RelNode.Aggregate", "RelNode.SubqueryScan"]
    }
