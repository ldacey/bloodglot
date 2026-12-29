"""Column lineage reference built on sqlglot, without the forms that sqlglot traces wrongly."""

from __future__ import annotations

import sqlglot
from sqlglot import exp
from sqlglot.lineage import Node, lineage
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import build_scope

type Schemas = dict[str, list[str]]


def inline_named_windows(tree: exp.Expr) -> None:
    """Copies the clauses of each named window into the calls that use it.

    Args:
        tree: Parsed query that is changed in place.
    """
    for select in tree.find_all(exp.Select):
        definitions = {
            window.name.lower(): window for window in select.args.get("windows") or []
        }
        for call in list(select.find_all(exp.Window)):
            alias = call.args.get("alias")
            if call.parent_select is not select or alias is None:
                continue
            seen: set[str] = set()
            while alias is not None and alias.name.lower() not in seen:
                seen.add(alias.name.lower())
                definition = definitions[alias.name.lower()]
                for clause in ("partition_by", "order", "spec"):
                    inherited = definition.args.get(clause)
                    if inherited and not call.args.get(clause):
                        copied = (
                            [item.copy() for item in inherited]
                            if isinstance(inherited, list)
                            else inherited.copy()
                        )
                        call.set(clause, copied)
                alias = definition.args.get("alias")
            call.set("alias", None)


def _recursive_names(tree: exp.Expr) -> set[str]:
    """Returns the names of the CTEs that read themselves.

    Args:
        tree: Parsed query.
    """
    return {
        cte.alias.lower()
        for cte in tree.find_all(exp.CTE)
        if isinstance(cte.this, exp.SetOperation)
        and any(
            table.name.lower() == cte.alias.lower() and not table.db
            for table in cte.this.find_all(exp.Table)
        )
    }


def _is_trusted(node: Node, recursive: set[str]) -> bool:
    """Reports whether sqlglot traces a lineage node to the right columns.

    sqlglot gives every column inside a LATERAL relation to each of its outputs, and it
    follows a recursive CTE only through its anchor.

    Args:
        node: Node of a sqlglot lineage graph.
        recursive: Lowercase names of the recursive CTEs in the query.
    """
    return (
        not isinstance(node.source, exp.Lateral)
        and node.reference_node_name.lower() not in recursive
    )


def trace_inputs(
    sql: str, schemas: Schemas, dialect: str
) -> list[tuple[str, set[str] | None]]:
    """Traces every output column to its base columns, or to None where sqlglot is wrong.

    Args:
        sql: Query text.
        schemas: Table columns by table name.
        dialect: Dialect name recognized by sqlglot.
    """
    typed_schemas = {
        table: dict.fromkeys(columns, "VARCHAR") for table, columns in schemas.items()
    }
    parsed = sqlglot.parse_one(sql, read=dialect)
    inline_named_windows(parsed)
    recursive = _recursive_names(parsed)
    tree = qualify(parsed, schema=typed_schemas, dialect=dialect)
    scope = build_scope(tree)
    sources: list[tuple[str, set[str] | None]] = []

    for name in tree.named_selects:
        root = lineage(
            name, tree, schema=typed_schemas, dialect=dialect, scope=scope, copy=False
        )
        nodes = list(root.walk())
        if not all(_is_trusted(node, recursive) for node in nodes):
            sources.append((name.lower(), None))
            continue
        inputs = {
            f"{node.expression.name}.{node.name.rsplit('.', 1)[-1]}".replace('"', "")
            for node in nodes
            if not node.downstream and isinstance(node.expression, exp.Table)
        }
        sources.append((name.lower(), {item.lower() for item in inputs}))

    return sources
