"""Core Converter class - Lark Interpreter subclass for CEL-to-SQL conversion."""

from __future__ import annotations

import math
import re
import sys
import threading
from collections.abc import Callable, Container, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from fractions import Fraction
from functools import partial
from io import StringIO
from typing import Any

from lark import Token, Tree
from lark.visitors import Interpreter

from pycel2sql._constants import (
    DEFAULT_MAX_RECURSION_DEPTH,
    DEFAULT_MAX_SQL_OUTPUT_LENGTH,
    MAX_BYTE_ARRAY_LENGTH,
    MAX_COMPREHENSION_DEPTH,
)
from pycel2sql._errors import (
    ERR_MSG_SCHEMA_VALIDATION_FAILED,
    ConversionError,
    InvalidArgumentsError,
    InvalidByteArrayLengthError,
    InvalidDurationError,
    InvalidFieldNameError,
    InvalidSchemaError,
    MaxComprehensionDepthExceededError,
    MaxDepthExceededError,
    MaxOutputLengthExceededError,
    UnsupportedDialectFeatureError,
    UnsupportedExpressionError,
    UnsupportedOperationError,
)
from pycel2sql._operators import COMPARISON_OPERATORS, NULL_AWARE_OPS
from pycel2sql._utils import (
    decode_bytes_literal,
    escape_like_pattern,
    format_double,
    quote_java_regex,
    validate_no_null_bytes,
)
from pycel2sql.dialect._base import (
    Dialect,
    JsonListStep,
    ValueWriter,
    WriteFunc,
    json_computed_step,
    json_empty_step,
    json_list_step,
    json_path_reads_nothing,
)
from pycel2sql.schema import FieldSchema, Schema, field_is_json

# Annotation-only aliases for Lark parse-tree nodes. Safe at runtime because
# both this module and `_analysis.py` use `from __future__ import annotations`,
# so the subscripted generics are never evaluated. `Branch` mirrors lark's own
# `Tree.children` element type: a child is either a sub-tree or a leaf Token.
TreeT = Tree[Token]
Branch = TreeT | Token


# Go time.ParseDuration grammar: one or more <decimal><unit> terms.
_DURATION_UNIT_NS = {
    "ns": 1,
    "us": 1_000,
    "\u00b5s": 1_000,  # micro sign
    "\u03bcs": 1_000,  # Greek small letter mu
    "ms": 1_000_000,
    "s": 1_000_000_000,
    "m": 60_000_000_000,
    "h": 3_600_000_000_000,
}
_DURATION_TERM_RE = re.compile(
    r"([0-9]+(?:\.[0-9]*)?|\.[0-9]+)(ns|us|\u00b5s|\u03bcs|ms|s|m|h)"
)
_DURATION_RE = re.compile(rf"(?:{_DURATION_TERM_RE.pattern})+")
_DURATION_SQL_UNITS = (
    (3_600_000_000_000, "HOUR"),
    (60_000_000_000, "MINUTE"),
    (1_000_000_000, "SECOND"),
    (1_000_000, "MILLISECOND"),
    (1_000, "MICROSECOND"),
)


# The operator of the negation of a comparison.
_INVERSE_RELATIONS = {
    "relation_eq": "relation_ne",
    "relation_ne": "relation_eq",
    "relation_lt": "relation_ge",
    "relation_ge": "relation_lt",
    "relation_gt": "relation_le",
    "relation_le": "relation_gt",
}

# The operator of a comparison with its operands swapped.
_MIRRORED_RELATIONS = {
    "relation_eq": "relation_eq",
    "relation_lt": "relation_gt",
    "relation_gt": "relation_lt",
    "relation_le": "relation_ge",
    "relation_ge": "relation_le",
}


def _edges_to(tree: Branch, target: Branch) -> int:
    """The number of edges from ``tree`` down to its descendant ``target``
    (the same object), or 0 if ``target`` is not below it."""
    stack: list[tuple[Branch, int]] = [(tree, 0)]
    while stack:
        node, edges = stack.pop()
        if node is target:
            return edges
        if isinstance(node, Tree):
            stack.extend((child, edges + 1) for child in node.children)
    return 0


def _unsupported_comprehension(dialect: Dialect, what: str) -> UnsupportedDialectFeatureError:
    return UnsupportedDialectFeatureError(
        "this comprehension is not supported by this dialect",
        f"{type(dialect).__name__}: {what} is not supported",
    )


def _substitute_ident(tree: Branch, name: str, replacement: Branch) -> Branch:
    """A copy of ``tree`` with every identifier ``name`` replaced by
    ``replacement``: the literal itself when it is one, otherwise the
    expression in parentheses."""
    node: Branch = replacement
    while isinstance(node, Tree) and len(node.children) == 1 and node.data != "literal":
        node = node.children[0]
    if not (isinstance(node, Tree) and node.data == "literal"):
        node = Tree("paren_expr", [replacement])

    def copy(t: Branch) -> Branch:
        if not isinstance(t, Tree):
            return t
        if t.data == "ident" and str(t.children[0]) == name:
            return node
        return Tree(t.data, [copy(c) for c in t.children], getattr(t, "_meta", None))

    return copy(tree)


_SECONDS_FRACTION_RE = re.compile(r"\d{2}:\d{2}:\d{2}\.(\d+)")


def _fraction_digits(text: str) -> int:
    """The number of digits of a timestamp's fraction of a second, trailing
    zeros not counted: 0 for ``...07Z`` and ``...07.000Z``, 1 for ``.500``."""
    m = _SECONDS_FRACTION_RE.search(text)
    return len(m.group(1).rstrip("0")) if m else 0


def _strip_quotes(s: str) -> str:
    """Strip surrounding quotes from a CEL string literal token."""
    if s.startswith(('r"', "r'", 'R"', "R'")):
        s = s[1:]
    if s.startswith('"""') or s.startswith("'''"):
        return s[3:-3]
    if s.startswith('"') or s.startswith("'"):
        return s[1:-1]
    return s


def _has_top_level_operator(sql: str) -> bool:
    """True if ``sql`` has a space outside parentheses and quotes.

    Used on an accessor written with placeholder operands: a space at the top
    level separates terms (``EXTRACT(MONTH FROM x) - 1``), while one term
    (``EXTRACT(MONTH FROM x)``, ``(DAYOFWEEK(x) - 1)``) has none.
    """
    depth = 0
    quote: str | None = None
    for ch in sql:
        if quote is not None:
            if ch == quote:
                quote = None
        elif ch in "'\"`":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch.isspace() and depth == 0:
            return True
    return False


# The text family (conformance SPEC.md, "Addition and concatenation"): a
# column declared with one of these names is a string.
_TEXT_FAMILY = frozenset(
    {
        "string", "text", "varchar", "char", "character", "character varying",
        "bpchar", "tinytext", "mediumtext", "longtext", "keyword",
    }
)
_INT_FAMILY = frozenset(
    {"int", "integer", "bigint", "smallint", "tinyint", "int64", "int32", "long"}
)
_DOUBLE_FAMILY = frozenset({"double", "double precision", "float64", "float8"})


def _normalize_type(declared: str) -> str:
    """A declared type name, lower-cased, without an argument in parentheses
    (``VARCHAR(255)`` is ``varchar``) and with single spaces."""
    t = declared.strip().lower()
    if not t.startswith(("list<", "map<", "object<")):
        paren = t.find("(")
        if paren >= 0 and t.endswith(")"):
            t = t[:paren]
        t = " ".join(t.split())
    return t


def _declared_type_name(found: FieldSchema) -> str | None:
    """The normalized declared type of ``found``, or None where its schema
    does not declare one (``FieldSchema.type`` None)."""
    return None if found.type is None else _normalize_type(found.type)


def _cel_element_type(declared: str) -> str:
    """The CEL type a declared element type names: ``string`` for the text
    family, ``int`` for an integer type (``bigint``), ``double`` for a
    double, else the normalized name."""
    t = _normalize_type(declared)
    if t in _TEXT_FAMILY:
        return "string"
    if t in _INT_FAMILY:
        return "int"
    if t in _DOUBLE_FAMILY:
        return "double"
    return t


def _is_string_token(token: Token) -> bool:
    return token.type in ("STRING_LIT", "MLSTRING_LIT")


def _is_int_token(token: Token) -> bool:
    return token.type == "INT_LIT"


def _is_uint_token(token: Token) -> bool:
    return token.type == "UINT_LIT"


def _is_float_token(token: Token) -> bool:
    return token.type == "FLOAT_LIT"


def _is_bool_token(token: Token) -> bool:
    return token.type == "BOOL_LIT"


def _is_null_token(token: Token) -> bool:
    return token.type == "NULL_LIT"


def _is_bytes_token(token: Token) -> bool:
    return token.type == "BYTES_LIT"


def _get_literal_token(tree: Branch) -> Token | None:
    """Extract the literal token from a deeply-nested expression tree.

    Walks through the precedence chain to find a literal at the bottom.
    """
    node: TreeT | Token = tree
    while isinstance(node, Tree):
        if node.data == "literal":
            if node.children:
                tok = node.children[0]
                if isinstance(tok, Token):
                    return tok
            return None
        # Walk through single-child wrapper nodes
        if len(node.children) == 1:
            node = node.children[0]
        else:
            return None
    return None


def _int_literal(tree: Branch) -> int | None:
    """The value of an int literal, or None if ``tree`` is not one."""
    tok = _get_literal_token(tree)
    if tok is not None and _is_int_token(tok):
        return int(str(tok))
    return None


def _checked_list_index(token: Token) -> int:
    """The value of the int literal ``token`` used as a list index, refused
    with ``InvalidArgumentsError`` where it is negative or too large. Every
    reader of a literal list index checks it here: ``member_index`` and the
    list step of a JSON path (``Converter._collect_json_chain``)."""
    idx = int(str(token))
    if idx < 0:
        raise InvalidArgumentsError(
            "negative array index not supported",
            f"array index {idx} is negative",
        )
    if idx > 2**31 - 1:
        raise InvalidArgumentsError(
            "array index overflow",
            f"array index {idx} is too large",
        )
    return idx


def _numeric_index_literal(tree: Branch) -> int | float | None:
    """The value of a literal list index that is a number: an int, a uint or
    a double literal, or the negation of one (``-1``). None for anything
    else."""
    node: Branch = tree
    negate = False
    while isinstance(node, Tree):
        if node.data == "unary" and len(node.children) == 2:
            head = node.children[0]
            if not (isinstance(head, Tree) and head.data == "unary_neg"):
                return None
            negate = not negate
            node = node.children[1]
            continue
        if node.data == "literal":
            break
        if len(node.children) != 1:
            return None
        node = node.children[0]
    token = _get_literal_token(node) if isinstance(node, Tree) else None
    if token is None:
        return None
    text = str(token)
    value: int | float
    if _is_int_token(token):
        value = int(text, 0) if text.lower().startswith(("0x", "-0x")) else int(text)
    elif _is_uint_token(token):
        body = text[:-1]
        value = int(body, 0) if body.lower().startswith("0x") else int(body)
    elif _is_float_token(token):
        try:
            value = float(text)
        except ValueError:
            return None
    else:
        return None
    return -value if negate else value


def _literal_list_step(value: int | float) -> JsonListStep:
    """The step of a literal list index: the index of the number where it is
    a whole number from 0 to 2^31 - 1 (``[1u]`` and ``[1.0]`` are ``[1]``),
    else a step that reads nothing, as CEL fails on the index (conformance
    SPEC.md, "List indexes that read nothing"). The bound is PostgreSQL's
    int4. No narrowing: the test is on the number as it is."""
    if isinstance(value, float):
        if not (value == value and value.is_integer() and 0 <= value <= 2**31 - 1):
            return json_empty_step()
        return json_list_step(int(value))
    if 0 <= value <= 2**31 - 1:
        return json_list_step(value)
    return json_empty_step()


def _children(node: Branch | None) -> list[Branch]:
    """Return a node's children, or [] for a leaf Token / None."""
    return node.children if isinstance(node, Tree) else []


def _tree_is_list_literal(tree: Branch) -> bool:
    """Check if a tree is a list literal (for IN operator)."""
    node: TreeT | Token = tree
    while isinstance(node, Tree):
        if node.data == "list_lit":
            return True
        if len(node.children) == 1:
            node = node.children[0]
        else:
            return False
    return False


# The argument counts of map() and filter() that are macros.
_LIST_MACRO_ARITIES = {"map": (2, 3), "filter": (2,)}


def _empty_list_chain(tree: Branch) -> tuple[int, int] | None:
    """If ``tree`` is the empty list, the literal ``[]`` or ``map()`` or
    ``filter()`` of one with a valid number of arguments (conformance
    SPEC.md, "Empty lists"): the number of nodes from ``tree`` down to the
    ``[]`` (as visiting it would count them) and the number of macros on the
    way. None otherwise. Iterative: a long chain costs no recursion."""
    nodes = 0
    macros = 0
    node: TreeT | Token = tree
    while True:
        while (
            isinstance(node, Tree)
            and node.data not in ("list_lit", "member_dot_arg")
            and len(node.children) == 1
        ):
            node = node.children[0]
            nodes += 1
        if not isinstance(node, Tree):
            return None
        nodes += 1
        if node.data == "list_lit":
            if _children(node.children[0] if node.children else None):
                return None
            return nodes, macros
        if node.data != "member_dot_arg" or len(node.children) != 3:
            return None
        arities = _LIST_MACRO_ARITIES.get(str(node.children[1]))
        if arities is None or len(_children(node.children[2])) not in arities:
            return None
        macros += 1
        node = node.children[0]


def _is_empty_literal_list(tree: Branch) -> bool:
    """Whether ``tree`` is the literal ``[]``, or a concatenation of such
    (``[] + []``), parentheses and wrappers seen through."""
    node: TreeT | Token = tree
    while isinstance(node, Tree) and len(node.children) == 1 and node.data != "list_lit":
        node = node.children[0]
    if not isinstance(node, Tree):
        return False
    if node.data == "list_lit":
        return not _children(node.children[0] if node.children else None)
    other = _concat_without_empty_literal(node)
    return other is not None and _is_empty_literal_list(other)


def _concat_without_empty_literal(node: Branch) -> Branch | None:
    """For ``a + []`` or ``[] + a``, the operand ``a``: an empty literal
    operand of ``+`` is left out on every dialect (conformance SPEC.md, "NULL
    lists in a concatenation"); ``[] + []`` is ``[]``. None for anything
    else."""
    if not (isinstance(node, Tree) and node.data == "addition" and len(node.children) == 2):
        return None
    op_node, rhs = node.children
    if not (isinstance(op_node, Tree) and op_node.data == "addition_add" and op_node.children):
        return None
    lhs = op_node.children[0]
    if _is_empty_literal_list(rhs):
        return lhs
    if _is_empty_literal_list(lhs):
        return rhs
    return None


def _is_empty_list_literal(tree: Branch) -> bool:
    """Whether ``tree`` is the empty list (see ``_empty_list_chain``)."""
    return _empty_list_chain(tree) is not None


# The value of a comprehension over an empty list, for the macros that give a
# boolean: exists() and exists_one() are false, all() is true.
_EMPTY_LIST_COMPREHENSIONS = {"exists": False, "exists_one": False, "all": True}


def _unwrap_to_data(tree: Branch, target_data: str) -> TreeT | None:
    """Unwrap single-child tree nodes to find a node with the given data."""
    node: TreeT | Token = tree
    while isinstance(node, Tree):
        if node.data == target_data:
            return node
        if len(node.children) == 1:
            node = node.children[0]
        else:
            return None
    return None



def _no_lists_of_lists(dialect: Dialect) -> UnsupportedDialectFeatureError:
    """The error for a list of lists where the dialect has no array of
    arrays (BigQuery; conformance SPEC.md, "Lists of lists")."""
    return UnsupportedDialectFeatureError(
        "a list of lists is not supported",
        f"{type(dialect).__name__} has no array of arrays",
    )

# Iteration variables in scope while a comprehension body's type is read,
# each with "string" where it ranges over strings (see _is_string_operand).
_Scope = frozenset[tuple[str, str | None]]

# Precedence levels of the grammar. With one child such a node is a step
# of the parse tree, not a node of the CEL expression, and so is an operator
# node (``addition_add``) whose parent is the binary node.
# An iteration variable's binding: bound, jsonb of its JSON elements (None
# for none), the fields of its row elements (None for none).
_Binding = tuple[bool, "bool | None", "list[FieldSchema] | None"]

_PRECEDENCE_RULES = frozenset(
    {"expr", "conditionalor", "conditionaland", "relation", "addition",
     "multiplication", "unary", "member", "primary"}
)
_LIST_RULES = frozenset({"exprlist", "fieldinits", "mapinits"})


def _is_cel_node(node: Tree[Token]) -> bool:
    """Whether the parse-tree node ``node`` is a node of the CEL expression
    (an operator, a call, a selection, an index, a literal, an identifier,
    a list or map), counted against ``max_depth``. A pair of parentheses is
    none: CEL's syntax tree has no node for it (conformance SPEC.md,
    "Limits")."""
    data = node.data
    if data in _LIST_RULES or data == "paren_expr":
        return False
    if data in _PRECEDENCE_RULES:
        return len(node.children) != 1
    head, _, _ = data.partition("_")
    return not (head in _PRECEDENCE_RULES and data != head and head != "member")


def expression_depths(tree: Branch) -> tuple[int, int]:
    """The nesting depth of the CEL expression ``tree``, counted in nodes of
    the expression (``_is_cel_node``), and the depth of its parse tree.
    Iterative, so a tree of any depth costs no recursion."""
    if not isinstance(tree, Tree):
        return 1, 1
    deepest = raw_deepest = 0
    pending: list[tuple[Tree[Token], int, int]] = [(tree, 0, 1)]
    while pending:
        node, depth, raw = pending.pop()
        if _is_cel_node(node):
            depth += 1
        if depth > deepest:
            deepest = depth
        if raw > raw_deepest:
            raw_deepest = raw
        for child in node.children:
            if isinstance(child, Tree):
                pending.append((child, depth, raw + 1))
    return deepest, raw_deepest


def bracket_depth(cel_expr: str) -> int:
    """The deepest nesting of ``(``, ``[`` and ``{`` in the CEL source,
    outside string and bytes literals. Each pair is a node of the expression
    (a group, a call, an index, a list or a map), so the expression is at
    least this deep: a source nested deeper than ``max_depth`` is refused
    before it is parsed, as a parser may recurse on it."""
    depth = deepest = 0
    i, n = 0, len(cel_expr)
    while i < n:
        ch = cel_expr[i]
        if ch in "\"'":
            j = i - 1
            raw = False
            while j >= 0 and cel_expr[j] in "rRbB":
                raw = raw or cel_expr[j] in "rR"
                j -= 1
            quote = cel_expr[i : i + 3] if cel_expr[i : i + 3] == ch * 3 else ch
            i += len(quote)
            while i < n and not cel_expr.startswith(quote, i):
                if cel_expr[i] == "\\" and not raw:
                    i += 1
                i += 1
            i += len(quote)
            continue
        if ch in "([{":
            depth += 1
            if depth > deepest:
                deepest = depth
        elif ch in ")]}":
            depth -= 1
        i += 1
    return deepest


_BINDING_MACROS = frozenset({"all", "exists", "exists_one", "map", "filter"})


def _free_identifiers(
    tree: Branch | None, tables: Container[str] = ()
) -> frozenset[str]:
    """The identifiers ``tree`` uses outside the scope of an iteration
    variable of that name: the variables it reads; and the field ``f`` of
    each ``t.f`` it reads where ``t`` is one of ``tables``, a column of the
    dataset in the scope of the SQL. Iterative."""
    found: set[str] = set()
    pending: list[tuple[Branch, frozenset[str]]] = (
        [(tree, frozenset())] if isinstance(tree, Tree) else []
    )
    while pending:
        node, bound = pending.pop()
        if not isinstance(node, Tree):
            continue
        children = node.children
        if node.data == "ident":
            name = str(children[0])
            if name not in bound:
                found.add(name)
            continue
        if node.data == "member_dot" and len(children) == 2:
            table = _unwrap_ident(children[0])
            if table is not None and table not in bound and table in tables:
                found.add(str(children[1]))
        if (
            node.data == "member_dot_arg"
            and len(children) > 2
            and str(children[1]) in _BINDING_MACROS
            and isinstance(children[2], Tree)
        ):
            args = children[2].children
            var = _unwrap_ident(args[0]) if args else None
            if var is not None:
                pending.append((children[0], bound))
                inner = bound | {var}
                pending.extend((arg, inner) for arg in args[1:])
                continue
        pending.extend((child, bound) for child in children if isinstance(child, Tree))
    return frozenset(found)


_ASCII_LOWER = str.maketrans(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz"
)


def _fold_case(name: str) -> str:
    """``name`` with ASCII letters in lower case, for comparing SQL names
    as PostgreSQL and Spark resolve them; other characters are kept."""
    return name.translate(_ASCII_LOWER)


def _unwrap_ident(node: Branch) -> str | None:
    """The name of ``node`` if it is an identifier under single-child
    wrappers, else None."""
    while isinstance(node, Tree) and len(node.children) == 1 and node.data != "ident":
        node = node.children[0]
    if isinstance(node, Tree) and node.data == "ident":
        return str(node.children[0])
    return None


class _IterBinding:
    """An iteration variable of one comprehension, for
    ``_rename_case_colliding_iter_vars``: its identifier node, the
    identifiers that read it, and whether it must be renamed."""

    __slots__ = ("name", "node", "refs", "rename")

    def __init__(self, name: str, node: Tree[Token]) -> None:
        self.name = name
        self.node = node
        self.refs: list[Tree[Token]] = []
        self.rename = False


def _ident_node(node: Branch) -> Tree[Token] | None:
    """The identifier node under single-child wrappers of ``node``, or None."""
    while isinstance(node, Tree) and len(node.children) == 1 and node.data != "ident":
        node = node.children[0]
    if isinstance(node, Tree) and node.data == "ident":
        return node
    return None


def _rename_case_colliding_iter_vars(
    tree: Branch,
    environment_names: Callable[[], Iterable[str]],
    aliases: Mapping[str, str],
    max_length: int | None = None,
    validate_name: Callable[[str], None] | None = None,
) -> None:
    """Rename, in ``tree`` itself, each iteration variable that equals,
    ignoring ASCII case and not exactly, a name referenced inside its
    comprehension (its predicate or transform and any comprehension within
    them): an outer iteration variable or a variable of the environment.
    Its new name is the first of ``v_1``, ``v_2``, ... that equals, ignoring
    case, no variable of the environment (``environment_names``, case-folded,
    read only when a rename is needed), no iteration variable of the
    expression and no name generated before it (conformance SPEC.md, "JSON
    lists", "Two names that differ only in case, both read"). Where the name
    with its suffix is longer than ``max_length``, the dialect's limit for an
    alias, the base is truncated to leave room for the suffix; a shortened
    name must still be free, else the next suffix is tried. The CEL scoping
    is kept: the identifiers that read the variable are renamed with it. An
    iteration variable whose CEL name is itself past ``max_length`` raises
    ``InvalidFieldNameError`` (SPEC.md, "Limits", "Identifier length"), and
    each one is checked by ``validate_name``, the dialect's field-name rules
    for it (characters, reserved words), where its comprehension binds it:
    whether or not its body reads it, and before any dialect-specific form
    (OpenSearch's expansion of a literal list writes no name at all).

    One pass over the tree; each identifier is compared with the iteration
    variables around it, whose number the comprehension nesting limit bounds.
    Iterative."""
    bindings: list[_IterBinding] = []
    # (node, the iteration variables in scope, innermost last)
    pending: list[tuple[Branch, tuple[_IterBinding, ...]]] = [(tree, ())]
    while pending:
        node, scope = pending.pop()
        if not isinstance(node, Tree):
            continue
        children = node.children
        if node.data == "ident":
            name = str(children[0])
            target = len(scope)
            for i in range(len(scope) - 1, -1, -1):
                if scope[i].name == name:
                    target = i
                    break
            if target < len(scope):
                scope[target].refs.append(node)
            # The iteration variables inside the scope of the name read, or
            # all of them for a variable of the environment.
            folded = {_fold_case(name)}
            if target == len(scope):
                folded.add(_fold_case(aliases.get(name, name)))
            for inner in scope[target + 1 if target < len(scope) else 0:]:
                if inner.name != name and _fold_case(inner.name) in folded:
                    inner.rename = True
            continue
        if (
            node.data == "member_dot_arg"
            and len(children) > 2
            and str(children[1]) in _BINDING_MACROS
            and isinstance(children[2], Tree)
        ):
            args = children[2].children
            var_node = _ident_node(args[0]) if args else None
            if var_node is not None:
                binding = _IterBinding(str(var_node.children[0]), var_node)
                if max_length is not None and len(binding.name.encode()) > max_length:
                    # SPEC.md, "Limits", "Identifier length": the dialect
                    # would truncate it, and two names alike up to the limit
                    # would become one.
                    raise InvalidFieldNameError(
                        "iteration variable name too long",
                        f"iteration variable '{binding.name}' exceeds the "
                        f"dialect's alias limit of {max_length}",
                    )
                if validate_name is not None:
                    validate_name(binding.name)
                bindings.append(binding)
                inner_scope = (*scope, binding)
                # Pushed in reverse, so that bindings are met in source order.
                pending.extend((arg, inner_scope) for arg in reversed(args[1:]))
                pending.append((children[0], scope))
                continue
        pending.extend((child, scope) for child in reversed(children) if isinstance(child, Tree))
    if not any(binding.rename for binding in bindings):
        return
    taken = {_fold_case(name) for name in environment_names()}
    taken.update(_fold_case(binding.name) for binding in bindings)
    for binding in bindings:
        if not binding.rename:
            continue
        n = 1
        new_name = _generated_name(binding.name, n, max_length)
        while _fold_case(new_name) in taken:
            n += 1
            new_name = _generated_name(binding.name, n, max_length)
        taken.add(_fold_case(new_name))
        for ident in (binding.node, *binding.refs):
            old = ident.children[0]
            ident.children[0] = (
                old.update(value=new_name) if isinstance(old, Token) else Token("IDENT", new_name)
            )


def _generated_name(base: str, n: int, max_length: int | None) -> str:
    """``base`` followed by ``_n``, the base truncated so that the whole fits
    ``max_length`` characters where there is a limit (conformance SPEC.md,
    "JSON lists"). A CEL identifier is ASCII, so characters are bytes."""
    suffix = f"_{n}"
    if max_length is not None and len(base) + len(suffix) > max_length:
        base = base[: max(max_length - len(suffix), 1)]
    return base + suffix


def _paren_chain_operand(node: Branch) -> Tree[Token] | None:
    """For the operand of a field or index step that is parenthesized,
    ``(t.doc)`` or ``((tree)["a"])``, the innermost ``member`` node inside
    the parentheses, seen through every pair and the single-child precedence
    wrappers between them. None where the operand has no parentheses or holds
    more than a single chain (``(a + b)``). Parentheses are no node of CEL's
    syntax tree (conformance SPEC.md, "Limits"), so ``(x).k`` is ``x.k``."""
    crossed = False
    last_member: Tree[Token] | None = None
    current: Branch = node
    while isinstance(current, Tree) and len(current.children) == 1:
        if current.data == "paren_expr":
            crossed = True
        elif current.data == "member":
            last_member = current
        inner = current.children[0]
        if not isinstance(inner, Tree):
            break
        current = inner
    if not crossed or last_member is None:
        return None
    # The innermost member must sit inside the last pair of parentheses.
    probe: Branch = last_member
    while isinstance(probe, Tree) and len(probe.children) == 1:
        if probe.data == "paren_expr":
            return None
        probe = probe.children[0]
    return last_member


# The class of a node for _fold_json_key_indexes: a JSON value, or the name
# of a table of the schemas.
_JSON_VALUE = ""


def _fold_json_key_indexes(
    tree: Branch,
    is_json_variable: Callable[[str], bool],
    is_table: Callable[[str], bool],
    is_json_column: Callable[[str, str], bool],
    validate_key: Callable[[str], None],
    computed_index_kind: Callable[[Branch, bool], str | None] | None = None,
) -> tuple[set[int], dict[int, str]]:
    """Rewrite, in ``tree`` itself, each index by a string literal on a JSON
    value (``tree["a"]``, ``tree.a["b"]``, ``product.metadata["specs"]``) as
    the field of that name (``tree.a``): the two are the same step, so a key
    chain is the field chain with its keys and is written by the same path
    builder in every context (conformance SPEC.md, "JSON key chains"). Each
    key is checked by ``validate_key`` as it is folded, so a key that is not a
    plain name is refused at any step of a chain ("Keys that are not plain
    names").

    A JSON value is a JSON variable (``is_json_variable``) that no iteration
    variable around it hides, a JSON column of a table (``table.col``,
    ``is_json_column``), the iteration variable of a comprehension whose
    range is a JSON value (``product.items.exists(i, i["sku"] == "A1")``:
    its elements are JSON, "Chains on loop elements"), and any field, key or
    list-index step on one. A list index stays as it is, and the keys after it
    continue the one JSON path (``t.rows[0]["a"]`` is ``t.rows[0].a``, "A
    chain after a list index").

    One pass down the tree to record the iteration variables in scope, each
    with its range, then one pass up that classifies each node once from its
    child's class: linear in the size of the tree, whatever the length of a
    chain. A range is classified before the body of its comprehension (the
    body is queued so that it is reached first going down, and so last going
    up). Iterative.

    An index that is a number literal of any kind (``[0]``, ``[1u]``,
    ``[1.0]``, ``[-1]``) is a list step too, and so is a computed index that
    ``computed_index_kind`` names (``"int"`` or ``"json"``), given the index
    and whether it is a JSON value itself (conformance SPEC.md, "Computed
    list indexes", "An index into a JSON list").

    Returns the ids of the list-index nodes whose operand is a JSON value
    (``Converter._json_list_steps``), and the kind of each computed one."""
    # The iteration variables in scope, each with the node of its range.
    Scope = dict[str, Tree[Token] | None]
    order: list[tuple[Tree[Token], Scope]] = []
    pending: list[tuple[Branch, Scope]] = [(tree, {})]
    while pending:
        node, scope = pending.pop()
        if not isinstance(node, Tree):
            continue
        order.append((node, scope))
        children = node.children
        if (
            node.data == "member_dot_arg"
            and len(children) > 2
            and str(children[1]) in _BINDING_MACROS
            and isinstance(children[2], Tree)
        ):
            args = children[2].children
            var_node = _ident_node(args[0]) if args else None
            if var_node is not None:
                source = children[0] if isinstance(children[0], Tree) else None
                inner = {**scope, str(var_node.children[0]): source}
                pending.append((children[0], scope))
                pending.append((args[0], scope))
                pending.extend((arg, inner) for arg in args[1:])
                continue
        pending.extend((child, scope) for child in children if isinstance(child, Tree))
    # A node's class: _JSON_VALUE, a table's name, or absent for neither.
    classes: dict[int, str] = {}
    list_steps: set[int] = set()
    computed: dict[int, str] = {}
    for node, scope in reversed(order):
        data = node.data
        children = node.children
        cls: str | None = None
        if data == "ident":
            name = str(children[0])
            if name in scope:
                source = scope[name]
                if source is not None and classes.get(id(source)) == _JSON_VALUE:
                    cls = _JSON_VALUE
            elif is_json_variable(name):
                cls = _JSON_VALUE
            elif is_table(name):
                cls = name
        elif data in ("member", "primary") and len(children) == 1:
            cls = classes.get(id(children[0]))
        elif data in ("member_dot", "member_index") and len(children) == 2:
            # A parenthesized operand that is a JSON value or a table is the
            # operand itself: the parentheses are dropped, so the chain is
            # one path for every reader of the tree (_collect_json_chain).
            operand = _paren_chain_operand(children[0])
            if operand is not None and classes.get(id(operand)) is not None:
                children[0] = operand
        if data == "member_dot" and len(children) == 2:
            inner_cls = classes.get(id(children[0]))
            if inner_cls == _JSON_VALUE or (
                inner_cls is not None and is_json_column(inner_cls, str(children[1]))
            ):
                cls = _JSON_VALUE
        elif data == "member_index" and len(children) == 2:
            if classes.get(id(children[0])) == _JSON_VALUE:
                key = _get_literal_token(children[1])
                if key is not None and _is_string_token(key):
                    raw_key = _strip_quotes(str(key))
                    validate_key(raw_key)
                    node.data = "member_dot"
                    node.children = [children[0], Token("IDENT", raw_key)]
                    cls = _JSON_VALUE
                elif _numeric_index_literal(children[1]) is not None:
                    # A list index into a JSON value: a step of the path
                    # (_collect_json_chain).
                    list_steps.add(id(node))
                    cls = _JSON_VALUE
                elif key is None and computed_index_kind is not None:
                    index: Branch = children[1]
                    while (
                        isinstance(index, Tree)
                        and len(index.children) == 1
                        and isinstance(index.children[0], Tree)
                    ):
                        index = index.children[0]
                    kind = computed_index_kind(
                        children[1], classes.get(id(index)) == _JSON_VALUE
                    )
                    if kind is not None:
                        list_steps.add(id(node))
                        computed[id(node)] = kind
                        cls = _JSON_VALUE
        if cls is not None:
            classes[id(node)] = cls
    return list_steps, computed


def dismantle(tree: Branch) -> None:
    """Take the parse tree ``tree`` apart from the leaves up, iteratively, so
    that freeing it does not recurse once for each level of a deep tree,
    which can exhaust a small thread stack."""
    pending: list[Branch] = [tree]
    order: list[Tree[Token]] = []
    while pending:
        node = pending.pop()
        if isinstance(node, Tree):
            order.append(node)
            pending.extend(node.children)
    for node in reversed(order):
        node.children = []


# Python frames a conversion may use for each level of the parse tree: the
# visit of a node, the visitor method, the callbacks a dialect calls back
# through, and the type inference that reads a subtree from inside a visit.
_FRAMES_PER_LEVEL = 12
# Visit steps (Converter._depth) allowed for each level of max_depth.
_VISIT_STEPS_PER_LEVEL = 10
_recursion_lock = threading.Lock()
_recursion_users = 0
_recursion_saved = 0


@contextmanager
def recursion_room(tree_depth: int) -> Iterator[None]:
    """Raise Python's recursion limit, while a conversion runs, to what a
    parse tree ``tree_depth`` deep needs. The tree is first checked against
    ``max_depth`` (``Converter.check_nesting``), so the room is bounded. The
    limit is restored when the last conversion that raised it ends."""
    global _recursion_users, _recursion_saved
    needed = tree_depth * _FRAMES_PER_LEVEL + 1000
    with _recursion_lock:
        if _recursion_users == 0:
            _recursion_saved = sys.getrecursionlimit()
        _recursion_users += 1
        if sys.getrecursionlimit() < needed:
            sys.setrecursionlimit(needed)
    try:
        yield
    finally:
        with _recursion_lock:
            _recursion_users -= 1
            if _recursion_users == 0:
                sys.setrecursionlimit(_recursion_saved)


class Converter(Interpreter[Token, None]):
    """Converts a CEL Lark parse tree into a SQL WHERE clause string."""

    def __init__(
        self,
        dialect: Dialect,
        schemas: dict[str, Schema] | None = None,
        max_depth: int = DEFAULT_MAX_RECURSION_DEPTH,
        max_output_length: int = DEFAULT_MAX_SQL_OUTPUT_LENGTH,
        parameterize: bool = False,
        validate_schema: bool = False,
        json_variables: frozenset[str] | Mapping[str, str] | None = None,
        column_aliases: dict[str, str] | None = None,
        variables: frozenset[str] | None = None,
        param_start_index: int = 1,
    ) -> None:
        self._w = StringIO()
        self._dialect = dialect
        self._schemas = schemas or {}
        self._max_depth = max_depth
        self._max_output_length = max_output_length
        self._depth = 0
        self._comprehension_depth = 0
        self._parameterize = parameterize
        self._parameters: list[Any] = []
        self._param_count = max(1, param_start_index) - 1
        self._comprehension_vars: set[str] = set()
        # Iteration variables bound to the elements of a JSON array of objects,
        # each a JSON value, and whether the column is jsonb.
        self._json_element_vars: dict[str, bool] = {}
        # > 0 while a JSON loop element standing bare is written as its
        # text: an operand of a comparison (checklist P).
        self._text_json_elements = 0
        # The list-index nodes on a JSON value (_fold_json_key_indexes): a
        # step of the JSON path where more steps follow ("A chain after a
        # list index").
        self._json_list_steps: set[int] = set()
        # The computed ones among them, each "int" (an index whose CEL type
        # is int) or "json" (an index read from JSON).
        self._computed_list_steps: dict[int, str] = {}
        # Iteration variables bound to the elements of a repeated field whose
        # FieldSchema.schema describes one element (an OpenSearch nested
        # field), and those fields.
        self._iter_var_fields: dict[str, list[FieldSchema]] = {}
        # For each bound iteration variable, the binding of its name around
        # the comprehension, one per nesting: a comprehension's list is read
        # in that scope, and it is restored when the comprehension ends.
        self._outer_bindings: dict[str, list[_Binding]] = {}
        # The tree convert() was given, and the names of the form of a Spark
        # filter() accumulator in it (see _accumulator_name), read once.
        self._root_tree: Branch | None = None
        self._accumulator_like_names: set[str] | None = None
        self._validate_schema = validate_schema
        self._json_variables: frozenset[str] = frozenset(json_variables or ())
        # The CEL type of each JSON variable's values, where the caller gave it.
        self._json_value_types: dict[str, str] = (
            {name: str(t).strip() for name, t in json_variables.items()}
            if isinstance(json_variables, Mapping)
            else {}
        )
        self._column_aliases: dict[str, str] = column_aliases or {}
        # The variables the environment declares (the ``variables`` option),
        # or None: then the names the expression uses freely stand for them
        # (_free_names, read once). Both kept with names case-folded
        # (_fold_case); _folded_names adds the JSON variables, tables and
        # columns to the declared names.
        self._declared_variables = variables
        self._free_names: frozenset[str] | None = None
        self._folded_names: frozenset[str] | None = None
        # Nodes (by id) that nothing can precede in the SQL: the whole
        # condition, or the whole of a parenthesized group. See
        # _write_json_safe_operand.
        self._whole_nodes: set[int] = set()
        # Operands (by id) of a comparison of two timestamps on a dialect that
        # compares their julianday() (SQLite). See _write_julian_day_operand.
        self._julian_operands: set[int] = set()
        # The iteration variables of the Spark exists() lambdas being written
        # away from the top (see _null_safe_operands).
        self._below_exists_vars: list[str] = []
        # Nodes (by id) that are an operand of AND.
        self._and_operands: set[int] = set()
        # Conditions (by id) at the top: nothing but AND and OR between them
        # and the top of the WHERE clause, or of a comprehension subquery's
        # WHERE (conformance SPEC.md, "Missing keys and JSON null"). There
        # FALSE and NULL select the same rows; elsewhere a condition must be
        # NULL exactly where CEL fails.
        self._top_nodes: set[int] = set()
        # Nodes (by id) that are the operand of NOT.
        self._not_operands: set[int] = set()
        # Nodes (by id, below precedence wrappers) that are an operand of a
        # comparison or ``in``: a condition written ``a = 1`` is
        # parenthesized there (``exists_one()``).
        self._relation_operands: set[int] = set()
        # Nodes (by id, below parentheses) that are the operand of a NOT that
        # is itself at the top (see _top_nodes). See
        # Dialect.any_of_subquery_needs_truth_test.
        self._top_not_operands: set[int] = set()
        # Above zero while writing a value rather than a condition: a
        # conditional (its condition and branches) or an operand of a
        # comparison. On OpenSearch an exists() over a list held in a field
        # has no value there.
        self._value_depth = 0
        # Conditions (by id, below parentheses) of a conditional's CASE.
        self._case_conditions: set[int] = set()
        # True while writing an operand of integer / or %, or the argument of
        # timestamp() of an int: a JSON int there is cast to the dialect's
        # integer type (conformance SPEC.md, "JSON numbers").
        self._json_int_cast = False
        # Concatenations covered by the NULL guard of a concatenation they
        # are an operand of (see _write_list_concat), by id.
        self._guarded_concats: set[int] = set()
        # How many Spark failure tests F(e) have been written (see
        # _write_lambda_comprehension, which guards a filter() with one).
        self._failure_tests_written = 0
        # True while writing an operand of integer /: a timestamp accessor
        # there is cast to the dialect's integer type where its SQL
        # is not an integer (Dialect.accessor_is_integer), so that the
        # division truncates.
        self._accessor_int_cast = False
        # True while writing an operand of integer / or %: a duration
        # accessor there is cast to the dialect's integer type where its SQL
        # is not an integer (Dialect.duration_total_is_integer).
        self._duration_int_cast = False
        # _is_int_expression by (node id, comprehension variables), so that
        # the type inference stays linear in the size of the tree.
        self._int_memo: dict[tuple[int, frozenset[str]], bool] = {}
        # _is_string_operand (levels 0) and _has_string_elements by (node id,
        # levels, scope and comprehension variables), likewise.
        self._string_memo: dict[tuple[int, int, tuple[_Scope, frozenset[str]]], bool] = {}
        self._started = False
        if self._validate_schema and not self._schemas:
            raise InvalidSchemaError(
                ERR_MSG_SCHEMA_VALIDATION_FAILED,
                "validate_schema=True requires at least one schema to be provided",
            )

    @property
    def result(self) -> str:
        return self._w.getvalue()

    @property
    def parameters(self) -> list[Any]:
        return self._parameters

    def _check_limits(self) -> None:
        # The expression's own depth is checked against max_depth before the
        # visit (check_nesting). A visit takes more than one step for some
        # nodes of the expression (a conditional's branches, a comprehension's
        # parts), so the steps are held to a multiple of it, a guard against
        # recursion the expression's depth does not show.
        if self._depth > self._max_depth * _VISIT_STEPS_PER_LEVEL:
            raise MaxDepthExceededError(
                "maximum recursion depth exceeded",
                f"depth {self._depth} exceeds limit {self._max_depth}",
            )
        if self._w.tell() > self._max_output_length:
            raise MaxOutputLengthExceededError(
                "maximum SQL output length exceeded",
                f"output length exceeds limit {self._max_output_length}",
            )

    def check_nesting(self, tree: Branch) -> int:
        """Fail with ``MaxDepthExceededError`` where the expression ``tree``
        nests deeper than ``max_depth`` (conformance SPEC.md, "Limits"),
        before anything recurses into it. Returns the parse tree's depth."""
        depth, tree_depth = expression_depths(tree)
        if depth > self._max_depth:
            raise MaxDepthExceededError(
                "maximum recursion depth exceeded",
                f"expression depth {depth} exceeds limit {self._max_depth}",
            )
        return tree_depth

    def convert(self, tree: Branch) -> str:
        """Convert the parse tree ``tree``: its depth is checked first, and
        the length of the SQL last, on the SQL as written, its last term too
        (conformance SPEC.md, "Limits"). Parameterized, the text and bytes
        bound to it count as they would written inline."""
        tree_depth = self.check_nesting(tree)
        self._root_tree = tree
        _rename_case_colliding_iter_vars(
            tree,
            self._environment_names,
            self._column_aliases,
            self._dialect.generated_name_max_length(),
            self._dialect.validate_iteration_variable_name,
        )
        self._json_list_steps, self._computed_list_steps = _fold_json_key_indexes(
            tree,
            self._json_variables.__contains__,
            self._schemas.__contains__,
            self._is_field_json,
            self._dialect.validate_json_key,
            self._computed_index_kind,
        )
        # Answers given during the fold saw no list steps yet.
        self._int_memo.clear()
        self._accumulator_like_names = None
        self._free_names = None
        with recursion_room(tree_depth):
            self.visit(tree)
        result = self.result
        length = len(result) + sum(
            len(value) for value in self._parameters if isinstance(value, (str, bytes))
        )
        if length > self._max_output_length:
            raise MaxOutputLengthExceededError(
                "maximum SQL output length exceeded",
                f"output length {length} exceeds limit {self._max_output_length}",
            )
        return result

    def _add_param(self, value: Any) -> int:
        """Add a parameter and return its 1-based index."""
        self._param_count += 1
        self._parameters.append(value)
        return self._param_count

    def _visit_child(self, tree: Branch) -> None:
        """Visit a child node, incrementing depth."""
        self._depth += 1
        try:
            self._check_limits()
            self.visit(tree)
        finally:
            self._depth -= 1

    # ---- Top-level entry ----

    def visit(self, tree: Branch) -> Any:
        """Override to handle Token children transparently."""
        if isinstance(tree, Token):
            # Bare tokens shouldn't appear at this level normally,
            # but handle gracefully
            self._w.write(str(tree))
            return None
        if not self._started:
            # The root of the expression: a comparison that is all of it is
            # the whole condition.
            self._started = True
            self._mark_whole(tree)
            self._mark_top(tree)
            constant = self._constant_condition(tree)
            if constant is not None:
                self._dialect.write_constant_condition(self._w, constant)
                return None
            if self._is_boolean_field(tree):
                visit = super().visit
                self._dialect.write_boolean_field_predicate(self._w, lambda: visit(tree))
                return None
        return super().visit(tree)

    def _mark_top(self, tree: Branch) -> None:
        """Record the condition ``tree`` as one at the top (see ``_top_nodes``)."""
        self._top_nodes.add(id(self._unwrap_precedence(tree)))

    def _is_top(self, tree: Branch) -> bool:
        """Whether the condition ``tree`` is at the top (see ``_top_nodes``)."""
        return id(self._unwrap_precedence(tree)) in self._top_nodes

    def _mark_whole(self, tree: Branch) -> None:
        """Record the node that ``tree`` consists of, below its wrappers, as
        one that nothing precedes: a comparison or a predicate call such as
        ``startsWith`` that is the whole condition or the whole group."""
        node = self._unwrap_precedence(tree)
        if isinstance(node, Tree):
            self._whole_nodes.add(id(node))

    # ---- expr: top-level, potentially ternary ----

    def expr(self, tree: TreeT) -> None:
        children = tree.children
        if len(children) == 3:
            # c ? a : b is CASE c WHEN TRUE THEN a WHEN FALSE THEN b END
            # (conformance SPEC.md, "Conditionals"): NULL where c is, as CEL
            # fails there, where CASE WHEN c ... ELSE b would take b. c is a
            # condition below the top, written once. The whole CASE is a value
            # (see _value_depth).
            self._value_depth += 1
            try:
                self._case_conditions.add(id(self._unwrap(children[0])))
                self._w.write("CASE ")
                self._visit_predicate(children[0])
                self._w.write(" WHEN TRUE THEN ")
                self._write_conditional_branch(children[1], children[2])
                self._w.write(" WHEN FALSE THEN ")
                self._write_conditional_branch(children[2], children[1])
                self._w.write(" END")
            finally:
                self._value_depth -= 1
        elif len(children) == 1:
            self._visit_child(children[0])
        else:
            raise UnsupportedExpressionError(
                "unsupported expression structure",
                f"expr node has {len(children)} children",
            )

    def _write_conditional_branch(self, branch: Branch, other: Branch) -> None:
        """A branch of a conditional. An integer literal next to a branch that
        is not one goes through ``Dialect.write_conditional_int_literal``
        (OpenSearch: ``CAST(n AS LONG)``, conformance SPEC.md, "Conditionals")."""
        if _int_literal(branch) is not None and _int_literal(other) is None:
            self._dialect.write_conditional_int_literal(self._w, lambda: self._visit_child(branch))
            return
        if (
            _is_empty_list_literal(branch)
            and not _is_empty_list_literal(other)
            and self._dialect.write_empty_list_branch(self._w)
        ):
            # PostgreSQL cannot type ARRAY[]: '{}' takes the type of the
            # other branches (conformance SPEC.md, "Empty lists").
            return
        # A branch that is a conditional is written as it stands, without
        # its parentheses: CASE c WHEN TRUE THEN CASE ... END WHEN FALSE ...
        # (conformance SPEC.md, "Conditionals").
        self._visit_child(self._conditional_in_parens(branch) or branch)

    # ---- Logical operators ----

    def conditionalor(self, tree: TreeT) -> None:
        children = tree.children
        if len(children) == 2:
            if id(tree) in self._top_nodes:
                self._mark_top(children[0])
                self._mark_top(children[1])
            self._visit_predicate(children[0])
            self._w.write(" OR ")
            self._visit_predicate(children[1])
        elif len(children) == 1:
            self._visit_child(children[0])
        else:
            raise UnsupportedExpressionError(
                "unsupported OR expression",
                f"conditionalor has {len(children)} children",
            )

    def conditionaland(self, tree: TreeT) -> None:
        children = tree.children
        if len(children) == 2:
            # An operand of AND: a disjunction that a pushed-down negation
            # gives there is parenthesized (see _visit_negated).
            self._and_operands.update(id(self._unwrap_precedence(c)) for c in children)
            if id(tree) in self._top_nodes:
                self._mark_top(children[0])
                self._mark_top(children[1])
            self._visit_predicate(children[0])
            self._w.write(" AND ")
            self._visit_predicate(children[1])
        elif len(children) == 1:
            self._visit_child(children[0])
        else:
            raise UnsupportedExpressionError(
                "unsupported AND expression",
                f"conditionaland has {len(children)} children",
            )

    # ---- Comparison / relation ----

    def relation(self, tree: TreeT) -> None:
        children = tree.children
        if len(children) == 1:
            self._visit_child(children[0])
            return
        self._write_relation(tree, negated=False)

    def _write_relation(self, tree: TreeT, *, negated: bool) -> None:
        """A comparison or ``in``; with ``negated``, its negation written with
        the inverse operator (see ``Dialect.pushes_negation_down``). Its
        operands are values (see ``_value_depth``)."""
        self._value_depth += 1
        try:
            self._write_relation_operands(tree, negated=negated)
        finally:
            self._value_depth -= 1

    def _write_relation_operands(self, tree: TreeT, *, negated: bool) -> None:
        """See ``_write_relation``."""
        children = tree.children
        if len(children) != 2:
            raise UnsupportedExpressionError(
                "unsupported relation expression",
                f"relation has {len(children)} children",
            )

        # children[0] is the operator prefix node (e.g. relation_eq)
        # children[1] is the right operand
        op_node = children[0]
        rhs = children[1]

        if not isinstance(op_node, Tree):
            raise UnsupportedExpressionError(
                "unsupported relation operator",
                f"expected Tree, got {type(op_node)}",
            )

        op_name = op_node.data
        lhs = op_node.children[0]  # left operand is inside the prefix node
        self._relation_operands.update(
            (id(self._unwrap_precedence(lhs)), id(self._unwrap_precedence(rhs)))
        )

        # Nothing precedes the operand written first when the comparison is
        # the whole condition or the whole of a parenthesized group.
        whole = id(tree) in self._whole_nodes
        # A negation pushed down to this comparison puts it below NOT.
        top = not negated and id(tree) in self._top_nodes

        # Check for IN operator
        if op_name == "relation_in":
            if self._is_json_text_access(lhs) and not top:
                # x in list is false for a JSON null x.
                self._write_json_null_guarded(
                    lhs, False, lambda: self._write_relation_in(lhs, rhs, negated, whole, top)
                )
                return
            self._write_relation_in(lhs, rhs, negated, whole, top)
            return
        if negated:
            inverse = _INVERSE_RELATIONS.get(op_name)
            if inverse is None:
                raise UnsupportedExpressionError(
                    "unsupported comparison operator",
                    f"unknown relation operator: {op_name}",
                )
            op_name = inverse

        # Check for NULL comparisons
        rhs_literal = _get_literal_token(rhs)
        lhs_literal = _get_literal_token(lhs)

        # A duration compared with anything has no value that compares by
        # length on MySQL, SQLite and OpenSearch (conformance SPEC.md,
        # "Durations outside timestamp arithmetic"); nor has a duration plus
        # or minus a duration, which is a duration too.
        if (
            op_name in COMPARISON_OPERATORS
            and not self._dialect.supports_duration_values()
            and (self._is_duration_value(lhs) or self._is_duration_value(rhs))
        ):
            raise UnsupportedDialectFeatureError(
                "a duration outside timestamp arithmetic is not supported",
                f"{type(self._dialect).__name__} has no interval value that "
                "compares by length",
            )

        # A comparison of two timestamps on SQLite compares the julianday() of
        # each side (conformance SPEC.md, "Timestamp comparisons on SQLite").
        if (
            op_name in COMPARISON_OPERATORS
            and self._dialect.compares_timestamps_by_julian_day()
            and not (rhs_literal and _is_null_token(rhs_literal))
            and not (lhs_literal and _is_null_token(lhs_literal))
            and (self._is_timestamp_expression(lhs) or self._is_timestamp_expression(rhs))
        ):
            self._julian_operands.update((id(lhs), id(rhs)))

        # Two columns compared where the dialect cannot tell a missing field
        # from a value (OpenSearch), wherever the comparison is (SPEC.md,
        # "NULL columns").
        if (
            op_name in ("relation_eq", "relation_ne")
            and not self._dialect.compares_two_columns()
            and self._is_null_column(lhs)
            and self._is_null_column(rhs)
        ):
            raise UnsupportedDialectFeatureError(
                "comparing two columns is not supported by this dialect",
                f"{type(self._dialect).__name__}: == and != of two columns that may be "
                "missing have no form",
            )

        # Two values that can be null, one of them a dyn JSON value: the nulls
        # are compared where either is null, wherever the comparison is
        # (SPEC.md, "Two values that can be null").
        if op_name in ("relation_eq", "relation_ne"):
            pair = self._nullable_pair(lhs, rhs)
            if pair is not None:
                self._write_nullable_pair_comparison(
                    lhs, rhs, pair, COMPARISON_OPERATORS[op_name],
                    is_ne=op_name == "relation_ne",
                )
                return

        if op_name in NULL_AWARE_OPS:
            # NULL comparisons
            if rhs_literal and _is_null_token(rhs_literal):
                self._write_comparison_operand(lhs, rhs, bare_json=whole)
                self._w.write(" IS NULL" if op_name == "relation_eq" else " IS NOT NULL")
                return
            if lhs_literal and _is_null_token(lhs_literal):
                self._write_comparison_operand(rhs, lhs, bare_json=whole)
                self._w.write(" IS NULL" if op_name == "relation_eq" else " IS NOT NULL")
                return

            # BOOL comparisons
            for operand, other, literal in ((lhs, rhs, rhs_literal), (rhs, lhs, lhs_literal)):
                if not (literal and _is_bool_token(literal)):
                    continue
                value = str(literal).lower() == "true"
                is_not = op_name != "relation_eq"
                if self._is_condition_expression(operand) and (is_not or not top):
                    # A condition that is not a column is NULL only where CEL
                    # fails, and so must the comparison be: (e) != TRUE
                    # wherever it is, (e) = TRUE below the top (SPEC.md,
                    # "Comparisons with true and false"). Nothing precedes e
                    # inside the parentheses, which the dialect writes.
                    inner = self._unwrap_precedence(operand)
                    while isinstance(inner, Tree) and inner.data == "paren_expr":
                        inner = self._unwrap_precedence(inner.children[0])
                    self._mark_whole(inner)
                    self._dialect.write_condition_bool_comparison(
                        self._w,
                        partial(self._write_comparison_operand, inner, other, bare_json=True),
                        value,
                        is_not=is_not,
                    )
                    return
                self._dialect.write_bool_comparison(
                    self._w,
                    partial(self._write_comparison_operand, operand, other, bare_json=whole),
                    value,
                    is_not=is_not,
                )
                return

            # A column or an element of a list of scalars, whose NULL is CEL's
            # null, compared with a literal, a parameter or another such
            # value: != is null-safe wherever it is, and == below the top
            # (SPEC.md, "NULL columns"), where FALSE and NULL do not select
            # the same rows. == of two such values is null-safe at the top
            # too, since CEL's null == null is true.
            is_ne = op_name == "relation_ne"
            if self._null_safe_operands(lhs, rhs, ne=is_ne):
                def write_lhs() -> None:
                    self._write_comparison_operand(lhs, rhs, bare_json=whole)

                def write_rhs() -> None:
                    self._write_comparison_operand(rhs, lhs, bare_json=False)

                both_columns = self._is_null_column(lhs) and self._is_null_column(rhs)
                below = is_ne or both_columns or (
                    id(tree) in self._case_conditions
                    if self._dialect.null_safe_eq_in_case_condition_only()
                    else not top
                )
                if below:
                    # Beside an operand CEL may reject, the comparison is NULL
                    # where that operand fails (Spark: CASE WHEN F(e) THEN
                    # x <=> e END; conformance SPEC.md, "Comprehensions on
                    # Spark").
                    test = self._lambda_element_failure_test(lhs, rhs)
                    if test is not None:
                        self._failure_tests_written += 1
                        self._w.write("CASE WHEN ")
                        test()
                        self._w.write(" THEN ")
                    if is_ne:
                        self._dialect.write_null_safe_ne(self._w, write_lhs, write_rhs)
                    else:
                        self._dialect.write_null_safe_eq(self._w, write_lhs, write_rhs)
                    if test is not None:
                        self._w.write(" END")
                    return

        sql_op = COMPARISON_OPERATORS.get(op_name)
        if sql_op is None:
            raise UnsupportedExpressionError(
                "unsupported comparison operator",
                f"unknown relation operator: {op_name}",
            )

        # == of a dyn JSON value away from the top, and its != everywhere, test
        # for JSON null first (SPEC.md, "Missing keys and JSON null"): CEL's
        # null == "x" is false and null != "x" true, where SQL gives NULL.
        # Beside an operand that may fail but is never null (a value of a map
        # variable, arithmetic, a call, an index), the JSON-null branch also
        # requires that operand to be present (SPEC.md, "Beside an operand
        # that may fail").
        dyn = self._json_null_operand(lhs, rhs)
        if dyn is not None and op_name in ("relation_eq", "relation_ne"):
            is_ne = op_name == "relation_ne"
            if is_ne or not top:
                self._write_json_null_guarded(
                    dyn,
                    is_ne,
                    lambda: self._write_comparison(lhs, rhs, sql_op, whole=False),
                    self._failure_test(rhs if dyn is lhs else lhs),
                )
                return
        self._write_comparison(lhs, rhs, sql_op, whole=whole)

    def _write_relation_in(
        self, lhs: Branch, rhs: Branch, negated: bool, whole: bool, top: bool
    ) -> None:
        if negated:
            self._write_negated_in(lhs, rhs)
        else:
            self._visit_in(lhs, rhs, whole=whole, top=top)

    def _json_null_operand(self, lhs: Branch, rhs: Branch) -> Branch | None:
        """The operand of a comparison that is a JSON value of CEL type
        ``dyn`` (``_is_json_text_access``), which may be JSON null, if exactly
        one is; otherwise None."""
        lhs_dyn = self._is_json_text_access(lhs)
        rhs_dyn = self._is_json_text_access(rhs)
        if lhs_dyn == rhs_dyn:
            return None
        return lhs if lhs_dyn else rhs

    def _is_null_column(self, tree: Branch) -> bool:
        """Whether ``tree`` is a value whose NULL is CEL's ``null`` (SPEC.md,
        "NULL columns"): a column (a variable, or a field of a row-typed
        variable such as ``product.name``) that is not JSON and not a list, or
        the iteration variable of a comprehension over a list of scalars.
        Without a type checker this is read from the schemas and
        ``json_variables``: an identifier that is neither a JSON variable nor
        declared JSON or repeated is a column."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree):
            return False
        if node.data == "ident":
            name = str(node.children[0])
            if self._is_comprehension_var(name):
                return name not in self._json_element_vars and name not in self._iter_var_fields
            if name in self._json_variables:
                return False
            for schema in self._schemas.values():
                found = schema.find_field(name)
                if found is not None:
                    return not (found.is_json or found.is_jsonb or found.repeated)
            return True
        if node.data != "member_dot":
            return False
        cur: Branch = node
        while isinstance(cur, Tree) and cur.data == "member_dot":
            cur = self._unwrap(cur.children[0])
        if not (isinstance(cur, Tree) and cur.data == "ident"):
            return False
        root = str(cur.children[0])
        if self._is_comprehension_var(root) or self._is_json_variable_root(root):
            return False
        if self._is_field_json(root, self._get_first_field(node.children[0], str(node.children[1]))):
            return False
        if root not in self._schemas:
            return True
        found = self._object_path_field(node)
        return found is not None and not found.repeated

    def _null_safe_operands(self, lhs: Branch, rhs: Branch, *, ne: bool = False) -> bool:
        """Whether a comparison of ``lhs`` and ``rhs`` is written null-safe:
        one is a column or an element (``_is_null_column``) and the other a
        literal other than ``null`` or a boolean, or another such value; on
        Spark also an element beside any expression, for ``==`` inside an
        ``exists()`` away from the top or a ``forall()``
        (``_below_exists_vars``) and for ``!=`` in any lambda."""

        def is_literal(tree: Branch) -> bool:
            tok = _get_literal_token(tree)
            return tok is not None and not (_is_null_token(tok) or _is_bool_token(tok))

        lhs_col = self._is_null_column(lhs)
        rhs_col = self._is_null_column(rhs)
        if (lhs_col and (rhs_col or is_literal(rhs))) or (rhs_col and is_literal(lhs)):
            return True
        # Inside a Spark exists() away from the top, an element compared with
        # any expression (conformance SPEC.md, "Comprehensions on Spark").
        return (
            lhs_col and self._is_lambda_element(lhs, ne=ne) and not self._is_null_or_bool(rhs)
        ) or (rhs_col and self._is_lambda_element(rhs, ne=ne) and not self._is_null_or_bool(lhs))

    def _is_lambda_element(self, tree: Branch, *, ne: bool) -> bool:
        """For ``==``, the iteration variable of a comprehension in a Spark
        ``exists()`` away from the top or a ``forall()``
        (``_is_below_exists_element``); for ``!=``, of any Spark lambda."""
        if not ne:
            return self._is_below_exists_element(tree)
        if not self._dialect.comprehensions_as_lambdas():
            return False
        node = self._unwrap(tree)
        return (
            isinstance(node, Tree)
            and node.data == "ident"
            and self._is_comprehension_var(str(node.children[0]))
        )

    def _lambda_element_failure_test(
        self, lhs: Branch, rhs: Branch
    ) -> Callable[[], None] | None:
        """For a Spark comparison of a lambda element with another operand
        ``e``, the writer of ``e``'s failure test ``F(e)``
        (``_failure_test``); None where ``e`` needs none, or on another
        dialect, or where neither operand is such an element."""
        if not self._dialect.comprehensions_as_lambdas():
            return None
        for elem, other in ((lhs, rhs), (rhs, lhs)):
            node = self._unwrap(elem)
            if (
                isinstance(node, Tree)
                and node.data == "ident"
                and self._is_comprehension_var(str(node.children[0]))
            ):
                return self._failure_test(other)
        return None

    def _has_no_failure_test(self, tree: Branch) -> bool:
        """Whether ``e`` does not fail in CEL and its NULL is CEL's ``null``:
        a literal, a variable of the environment (a column, a JSON variable
        or an element), or a field of a row-typed variable
        (``product.name``)."""
        node = self._unwrap(tree)
        if _get_literal_token(node) is not None:
            return True
        if not isinstance(node, Tree):
            return False
        if node.data == "ident":
            return True
        if node.data == "member_dot" and self._obj_is_bare_root(node.children[0]):
            root = self._get_root_ident(node.children[0])
            if root is not None and root in self._iter_var_fields:
                # A field of an element of a list of rows: CEL fails on a
                # field of a null row (_row_element_field_test).
                return False
            return (
                root is not None
                and not self._is_comprehension_var(root)
                and not self._is_json_variable_root(root)
                and root in self._schemas
            )
        return False

    def _failure_test(self, tree: Branch) -> Callable[[], None] | None:
        """The failure test ``F(e)`` of SPEC.md's "Comprehensions on Spark":
        TRUE where CEL evaluates ``e`` without error, NULL where it fails,
        read from the form of ``e``. None for an operand with no test
        (``_has_no_failure_test``); for a conditional ``c ? a : b``, ``c IS
        NOT NULL`` when neither branch has a test, else ``CASE c WHEN TRUE
        THEN F(a) WHEN FALSE THEN F(b) END`` (``TRUE`` for a branch with
        none); for anything else ``e IS NOT NULL``. Each node is read once
        per level of conditional."""
        if self._has_no_failure_test(tree):
            return None
        node = self._unwrap(tree)
        row_test = self._row_element_field_test(node)
        if row_test is not None:
            return row_test
        if isinstance(node, Tree) and node.data == "expr" and len(node.children) == 3:
            cond, when_true, when_false = node.children
            test_a = self._failure_test(when_true)
            test_b = self._failure_test(when_false)

            def write_condition() -> None:
                self._value_depth += 1
                try:
                    self._case_conditions.add(id(self._unwrap(cond)))
                    self._visit_predicate(cond)
                finally:
                    self._value_depth -= 1

            if test_a is None and test_b is None:
                def write_both() -> None:
                    simple = self._has_no_failure_test(cond)
                    if not simple:
                        self._w.write("(")
                    write_condition()
                    if not simple:
                        self._w.write(")")
                    self._w.write(" IS NOT NULL")

                return write_both

            def write_case() -> None:
                self._w.write("CASE ")
                write_condition()
                self._w.write(" WHEN TRUE THEN ")
                (test_a or (lambda: self._w.write("TRUE")))()
                self._w.write(" WHEN FALSE THEN ")
                (test_b or (lambda: self._w.write("TRUE")))()
                self._w.write(" END")

            return write_case

        # NOT, AND, OR and a comparison bind less tightly than IS NOT NULL
        # (NOT active IS NOT NULL is NOT (active IS NOT NULL)), so such an
        # operand is parenthesized: (NOT active) IS NOT NULL.
        grouped = isinstance(node, Tree) and (
            node.data in ("conditionalor", "conditionaland", "relation")
            or (
                node.data == "unary"
                and len(node.children) == 2
                and isinstance(node.children[0], Tree)
                and node.children[0].data == "unary_not"
            )
        )

        def write_not_null() -> None:
            if grouped:
                self._w.write("(")
                self._visit_child(tree)
                self._w.write(")")
            else:
                # DuckDB: (page->>'title') IS NOT NULL after AND.
                self._write_json_safe_operand(
                    tree, lambda: self._visit_child(tree), bare_json=False
                )
            self._w.write(" IS NOT NULL")

        return write_not_null

    def _row_element_field_test(self, node: Branch) -> Callable[[], None] | None:
        """``r IS NOT NULL`` for ``r.name``, a declared field (not JSON) of
        ``r``, an element of a list of rows: CEL fails on a field of a null
        row, and a NULL field of a row that is present is CEL's ``null``
        (SPEC.md, "Comprehensions on Spark"). None for anything else."""
        if not (
            isinstance(node, Tree)
            and node.data == "member_dot"
            and self._obj_is_bare_root(node.children[0])
        ):
            return None
        root = self._get_root_ident(node.children[0])
        if root is None or root not in self._iter_var_fields:
            return None
        name = str(node.children[1])
        field = next((f for f in self._iter_var_fields[root] if f.name == name), None)
        if field is None or field.is_json or field.is_jsonb:
            return None

        def write_row_test() -> None:
            self._w.write(f"{root} IS NOT NULL")

        return write_row_test

    def _row_list_element_fields(self, source: Branch) -> list[FieldSchema] | None:
        """The fields of one element of ``source``, a list of rows: a
        repeated field whose ``schema`` describes an element, or whose
        ``element_type`` is ``object<t>`` for a table ``t`` of the schemas
        (``recs: list<object<rec>>``). None for anything else."""
        element = self._object_path_field(source)
        if element is None:
            node = self._unwrap(source)
            if not (isinstance(node, Tree) and node.data == "ident"):
                return None
            name = str(node.children[0])
            if self._is_comprehension_var(name) or self._is_json_variable_root(name):
                return None
            element = next(
                (
                    found
                    for schema in self._schemas.values()
                    if (found := schema.find_field(name)) is not None
                ),
                None,
            )
        if element is None or not element.repeated or element.is_json or element.is_jsonb:
            return None
        if element.schema:
            return element.schema
        element_type = element.element_type.strip()
        if element_type.lower().startswith("object<") and element_type.endswith(">"):
            row_schema = self._schemas.get(element_type[len("object<") : -1].strip())
            if row_schema is not None:
                return row_schema.fields
        return None

    def _is_below_exists_element(self, tree: Branch) -> bool:
        """The iteration variable of a Spark ``exists()`` written away from
        the top."""
        if not self._below_exists_vars:
            return False
        node = self._unwrap(tree)
        return (
            isinstance(node, Tree)
            and node.data == "ident"
            and str(node.children[0]) in self._below_exists_vars
        )

    @staticmethod
    def _is_null_or_bool(tree: Branch) -> bool:
        tok = _get_literal_token(tree)
        return tok is not None and (_is_null_token(tok) or _is_bool_token(tok))

    def _is_condition_expression(self, tree: Branch) -> bool:
        """A boolean expression that is not a column: a comparison, a logical
        operator, a negation, a conditional, a boolean method (comprehensions
        included) or function. NULL only where CEL fails (SPEC.md,
        "Comparisons with true and false")."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree):
            return False
        if node.data == "literal" or node.data in ("ident", "member_dot"):
            return False
        return self._is_bool_expression(node)

    def _write_json_null_guarded(
        self,
        value: Branch,
        if_null: bool,
        write_comparison: Callable[[], None],
        present: Callable[[], None] | None = None,
    ) -> None:
        """``CASE WHEN <value is JSON null> THEN <if_null> ELSE <comparison>
        END`` (SPEC.md, "Missing keys and JSON null"). A missing key gives a
        NULL type, so the ELSE, and NULL, as CEL fails there. Beside an
        operand ``e`` that may fail but is never null, ``present`` writes its
        failure test, ``e IS NOT NULL``, and the test is ``<value is JSON
        null> AND e IS NOT NULL`` (SPEC.md, "Beside an operand that may
        fail")."""
        self._w.write("CASE WHEN ")
        self._write_json_null_test(value)
        if present is not None:
            # NULL where a key is missing: a predicate that can fail, so a
            # Spark filter() around it is the aggregate() (conformance
            # SPEC.md, "Comprehensions on Spark").
            self._failure_tests_written += 1
            self._w.write(" AND ")
            present()
        self._w.write(" THEN TRUE ELSE " if if_null else " THEN FALSE ELSE ")
        write_comparison()
        self._w.write(" END")

    def _write_json_null_test(self, value: Branch, *, missing_is_null: bool = False) -> None:
        """The test that the ``dyn`` JSON value ``value`` is JSON null:
        ``Dialect.write_json_null_test``, which raises where the dialect has
        none (OpenSearch). An index of a JSON list is a step of the path, as
        a key is (``slots[0]``). ``missing_is_null`` as in the hook."""
        node = self._unwrap_precedence(value)
        index = (
            _get_literal_token(node.children[1])
            if isinstance(node, Tree) and node.data == "member_index"
            else None
        )
        if index is not None and _is_int_token(index) and not self._is_json_index_chain(node):
            assert isinstance(node, Tree)
            obj = node.children[0]
            idx = int(str(index))
            if self._json_list_column(obj) is not None:
                source = self._json_array_source(obj)
                if source is not None:
                    list_jsonb = source[1]
                else:
                    # A repeated JSON column named without its table: the
                    # schema says whether it is jsonb.
                    column = self._unwrap(obj)
                    found = self._list_field(column) if isinstance(column, Tree) else None
                    list_jsonb = found.is_jsonb if found is not None else True
                self._dialect.write_json_list_index_null_test(
                    self._w,
                    lambda: self._visit_child(obj),
                    [],
                    idx,
                    list_jsonb,
                    missing_is_null=missing_is_null,
                )
            else:
                write_base, keys, is_jsonb = self._json_value_path(obj)
                self._dialect.write_json_list_index_null_test(
                    self._w, write_base, keys, idx, is_jsonb, missing_is_null=missing_is_null
                )
        else:
            write_base, keys, is_jsonb = self._json_value_path(value)
            if json_path_reads_nothing(keys):
                # A read through an index that reads nothing is NULL, and so
                # is its JSON (conformance SPEC.md, "List indexes that read
                # nothing").
                self._dialect.check_json_list_index()
                self._dialect.write_json_read_null_test(
                    self._w, is_jsonb, missing_is_null=missing_is_null
                )
                return
            self._dialect.write_json_null_test(
                self._w, write_base, keys, is_jsonb, missing_is_null=missing_is_null
            )

    def _nullable_pair(self, lhs: Branch, rhs: Branch) -> tuple[bool, bool] | None:
        """For a comparison of two values that can be null, one of them a
        ``dyn`` JSON value (``_is_json_text_access``, null or missing) and
        the other another, or a column (``_is_null_column``, whose NULL is
        CEL's null and which is never missing), whether each is a ``dyn``
        value; None for any other pair (SPEC.md, "Two values that can be
        null")."""
        lhs_dyn = self._is_json_text_access(lhs)
        rhs_dyn = self._is_json_text_access(rhs)
        if not (lhs_dyn or rhs_dyn):
            return None
        if not (lhs_dyn or self._is_null_column(lhs)):
            return None
        if not (rhs_dyn or self._is_null_column(rhs)):
            return None
        return lhs_dyn, rhs_dyn

    def _write_nullable_pair_comparison(
        self, lhs: Branch, rhs: Branch, dyn: tuple[bool, bool], sql_op: str, *, is_ne: bool
    ) -> None:
        """``a == b`` of two values that can be null (``_nullable_pair``),
        wherever it is: ``CASE WHEN Na OR Nb THEN Na AND Nb ELSE a = b END``,
        and ``a != b`` with ``NOT (Na AND Nb)``, where ``N`` is the null test
        of each, NULL for a missing key: CEL fails there, compares the nulls
        where either is null, and the values otherwise. The ELSE uses the
        plain operator (SPEC.md, "Two values that can be null")."""

        def null_test(operand: Branch, is_dyn: bool) -> Callable[[], None]:
            if is_dyn:
                return lambda: self._write_json_null_test(operand, missing_is_null=True)

            def write_is_null() -> None:
                self._visit_child(operand)
                self._w.write(" IS NULL")

            return write_is_null

        test_a = null_test(lhs, dyn[0])
        test_b = null_test(rhs, dyn[1])
        # NULL where a key is missing: a predicate that can fail, so a Spark
        # filter() around it is the aggregate() (conformance SPEC.md,
        # "Comprehensions on Spark").
        self._failure_tests_written += 1
        self._w.write("CASE WHEN ")
        test_a()
        self._w.write(" OR ")
        test_b()
        self._w.write(" THEN NOT (" if is_ne else " THEN ")
        test_a()
        self._w.write(" AND ")
        test_b()
        self._w.write(") ELSE " if is_ne else " ELSE ")
        self._write_comparison(lhs, rhs, sql_op, whole=False)
        self._w.write(" END")

    def _write_comparison(self, lhs: Branch, rhs: Branch, sql_op: str, *, whole: bool) -> None:
        """``lhs <sql_op> rhs``; ``whole`` as in ``_write_comparison_operand``."""
        # A JSON value read as text (a field of a JSON column or of an element
        # of a JSON list) compared with a number is a JSON number
        # (SPEC.md, "JSON numbers"): the other operand says that it is one.
        # So is a JSON loop element standing bare, read as its text
        # (checklist P).
        lhs_number = (
            self._is_json_text_access(lhs) or self._is_bare_json_element(lhs)
        ) and self._says_number(rhs)
        rhs_number = (
            self._is_json_text_access(rhs) or self._is_bare_json_element(rhs)
        ) and self._says_number(lhs)
        if lhs_number:
            self._write_as_json_number(lhs)
        else:
            self._write_comparison_operand(lhs, rhs, bare_json=whole)
        self._w.write(f" {sql_op} ")
        if rhs_number:
            self._write_as_json_number(rhs)
        else:
            self._write_comparison_operand(rhs, lhs, bare_json=False)

    def _write_comparison_operand(self, tree: Branch, other: Branch, *, bare_json: bool) -> None:
        """Write one operand of a comparison whose other operand is ``other``.

        A one-step JSON access is parenthesized where the dialect needs it,
        unless ``bare_json`` (see ``_write_json_safe_operand``). An operand of
        a comparison of two timestamps on SQLite is its julianday()
        (``_write_julian_day_operand``).
        """
        if id(tree) in self._julian_operands:
            self._write_julian_day_operand(tree)
            return
        self._write_json_safe_operand(
            tree, lambda: self._visit_comparison_operand(tree, other), bare_json=bare_json
        )

    def _write_json_safe_operand(
        self, tree: Branch, write: Callable[[], None], *, bare_json: bool
    ) -> None:
        """Write the operand ``tree`` of an operator with ``write``.

        Where the dialect asks for it (DuckDB), a one-step JSON access is put
        in parentheses unless ``bare_json``: the operand is written first in a
        comparison (or ``LIKE``) that nothing precedes, the whole condition or
        the whole of a parenthesized group. DuckDB before 2.0 gives
        ``->``/``->>`` lower precedence than whatever stands to their left, so
        ``a AND j->>'k' = 'v'``, ``'v' = j->>'k'`` and ``'v' || j->>'k'`` are
        misread. A chain of two or more steps is already parenthesized by
        ``write_json_path``, and a function argument needs none.
        """
        if (
            not bare_json
            and self._dialect.json_comparison_operand_needs_parentheses()
            and self._is_single_step_json_access(tree)
        ):
            self._w.write("(")
            write()
            self._w.write(")")
            return
        write()

    def _is_single_step_json_access(self, tree: Branch) -> bool:
        """True if ``tree`` is written as a bare JSON access of exactly one key.

        A JSON number is not: it is written in a numeric form
        (``write_json_number``), which is not an access. An index of a list
        that is the JSON column itself (``slots[0]``, ``slots->>0``) is one.
        """
        if self._is_column_list_index(tree):
            return True
        return self._json_access_steps(tree) == 1

    def _is_column_list_index(self, tree: Branch) -> bool:
        """Whether ``tree`` is ``l[i]``, ``i`` an int literal, of a list that
        is a JSON column itself (``_json_list_column``)."""
        node = self._unwrap_precedence(tree)
        if not (isinstance(node, Tree) and node.data == "member_index"):
            return False
        return (
            self._is_list_step_node(node)
            and self._json_list_column(node.children[0]) is not None
        )

    def _is_list_step_node(self, node: TreeT) -> bool:
        """Whether the ``member_index`` node ``node`` indexes a list held in
        JSON: a list step of a JSON path (``_json_list_steps``), or an int
        literal index, of a repeated JSON column named without its table
        too."""
        if id(node) in self._json_list_steps:
            return True
        index = _get_literal_token(node.children[1])
        return index is not None and _is_int_token(index)

    def _json_access_steps(self, tree: Branch) -> int:
        """The number of JSON keys ``tree`` accesses as text, or 0 if it is not
        a JSON access written as text.

        Mirrors the JSON detection of ``member_dot`` and ``member_index``: a
        path on a ``json_variables`` root (every key a JSON key), or a
        ``table.json_column.key`` path on a schema-declared JSON column (the
        first part is the column).
        """
        node = self._unwrap_precedence(tree)
        if not isinstance(node, Tree) or node.data not in ("member_dot", "member_index"):
            return 0
        if node.data == "member_index":
            key = _get_literal_token(node.children[1])
            if key is None or not _is_string_token(key):
                return 0
        root_node, parts = self._collect_json_chain(node)
        root = self._get_root_ident(root_node)
        if self._is_json_variable_root(root):
            assert root is not None
            return 0 if self._is_json_number(root, parts) else len(parts)
        if node.data != "member_dot" or not root:
            return 0
        if not self._is_field_json(root, self._get_first_field(node.children[0], str(node.children[1]))):
            return 0
        return max(len(parts) - 1, 0)

    # Operator prefix handlers - they just delegate to relation
    def relation_eq(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    def relation_ne(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    def relation_lt(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    def relation_le(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    def relation_gt(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    def relation_ge(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    def relation_in(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    # ---- IN operator ----

    def _visit_in(
        self, lhs: Branch, rhs: Branch, *, whole: bool = False, top: bool = False
    ) -> None:
        """Handle the 'in' operator: x in [1,2,3], x in arr, or x in t.json_arr.

        ``whole`` is True when the membership test is the whole condition or
        the whole of a parenthesized group (see ``_write_comparison_operand``);
        ``top`` when it is at the top (see ``_top_nodes``).
        """
        # x in [] is false whatever x is (SPEC.md, "Empty lists"); where it
        # is a condition at the top, _visit_predicate has written it already.
        # Away from the top a JSON value that may be missing is not: CEL
        # fails on it ("Missing keys and JSON null").
        # A duration in a list is a duration outside timestamp arithmetic,
        # which has no value that compares on MySQL, SQLite and OpenSearch
        # (conformance SPEC.md, "Durations outside timestamp arithmetic").
        if not self._dialect.supports_duration_values() and self._is_duration_value(lhs):
            raise UnsupportedDialectFeatureError(
                "a duration outside timestamp arithmetic is not supported",
                f"{type(self._dialect).__name__} has no interval value to test "
                "membership by length",
            )
        if not self._dialect.supports_membership_in_conditional_list():
            target = self._unwrap(rhs)
            if isinstance(target, Tree) and target.data == "expr" and len(target.children) == 3:
                raise UnsupportedDialectFeatureError(
                    "membership in a conditional list is not supported",
                    f"{type(self._dialect).__name__} reads one value of a list in a CASE",
                )
        if _is_empty_list_literal(rhs):
            if not top and self._is_json_value(lhs):
                self._w.write("CASE WHEN ")
                self._write_comparison_operand(lhs, rhs, bare_json=False)
                self._w.write(" IS NOT NULL THEN FALSE END")
                return
            self._w.write("FALSE")
            return
        # x in <JSON array field> routes to a dialect-specific membership
        # predicate; a JSON array can't be tested with plain `= ANY(...)`.
        if not _tree_is_list_literal(rhs) and self._visit_in_json_array(lhs, rhs, top=top):
            return
        # A column or an element in a literal list below the top: CEL's
        # null in [...] is false, where SQL's membership is NULL (SPEC.md,
        # "NULL columns").
        if (
            not top
            and _tree_is_list_literal(rhs)
            and self._is_null_column(lhs)
            and not self._dialect.literal_list_membership_is_null_safe()
        ):
            self._w.write("CASE WHEN ")
            self._write_comparison_operand(lhs, rhs, bare_json=False)
            self._w.write(" IS NULL THEN FALSE ELSE ")
            self._dialect.write_array_membership(
                self._w,
                lambda: self._write_comparison_operand(lhs, rhs, bare_json=False),
                lambda: self._visit_child(rhs),
            )
            self._w.write(" END")
            return
        # Membership in a native list column away from the top, where the
        # dialect's form is false, not NULL, for a NULL list (SPEC.md, "NULL
        # list columns").
        if (
            not top
            and self._dialect.list_column_membership_needs_guard()
            and self._is_native_list_column(rhs)
        ):
            self._w.write("CASE WHEN ")
            self._visit_child(rhs)
            self._w.write(" IS NOT NULL THEN ")
            self._dialect.write_array_membership(
                self._w,
                lambda: self._write_comparison_operand(lhs, rhs, bare_json=False),
                lambda: self._visit_child(rhs),
            )
            self._w.write(" END")
            return
        # So is membership in a concatenation there, with the NULL test of
        # its lists: DuckDB's = ANY(l || ['z']) is false for a NULL l.
        concat_test = (
            self._list_null_test(rhs)
            if not top
            and self._dialect.concat_membership_needs_guard()
            and self._is_list_concatenation(self._unwrap(rhs))
            else None
        )
        if concat_test is not None:
            self._w.write("CASE WHEN ")
            concat_test()
            self._w.write(" THEN ")
            self._dialect.write_array_membership(
                self._w,
                lambda: self._write_comparison_operand(lhs, rhs, bare_json=False),
                lambda: self._visit_child(rhs),
            )
            self._w.write(" END")
            return
        # x in [1, 2, 3] / x in arr -> x = ANY(ARRAY[...]) / x = ANY(arr).
        # The element is written first, as the left operand of a comparison.
        # It is the left operand of = ANY / IN, which a one-step JSON access
        # on DuckDB is parenthesized for even when nothing precedes it.
        # A JSON value goes through write_json_value_membership (SPEC.md, "A
        # JSON value in a list").
        write = (
            self._dialect.write_json_value_membership
            if self._is_json_value(lhs)
            else self._dialect.write_array_membership
        )
        write(
            self._w,
            lambda: self._write_comparison_operand(lhs, rhs, bare_json=False),
            lambda: self._visit_child(rhs),
        )

    def _is_json_value(self, tree: Branch) -> bool:
        """Whether ``tree`` is a value read from a JSON key, which may be
        missing: a JSON access read as text, or a JSON number."""
        return bool(self._json_access_steps(tree) or self._is_json_number_access(tree))

    def _visit_in_json_array(self, lhs: Branch, rhs: Branch, *, top: bool = False) -> bool:
        """Route `x in <json array>` to the JSON-array membership dialect hooks.

        Returns True if the RHS is a JSON array (schema-declared JSON field,
        nested JSON access, or a flat JSON variable path) and the membership
        predicate was written; False to fall back to plain array membership.

        Away from the ``top``, a list read from a JSON key is NULL where the
        key is missing, and the membership is guarded: ``CASE WHEN <list> IS
        NOT NULL THEN ... END``, with ``<value> IS NOT NULL AND`` first for a
        JSON value (SPEC.md, "Missing keys and JSON null"), unless the
        dialect's form is NULL for a NULL list or value already
        (``Dialect.json_array_membership_is_null_safe``).
        """
        # The CASE follows the type of the list, whatever the value is.
        target = self._dyn_json_membership_target(rhs)
        if target is not None:
            self._write_dyn_json_membership(lhs, rhs, target, top=top)
            return True
        dyn_variable = self._is_dyn_json_variable(rhs)
        member = self._unwrap_to_member_dot(rhs)
        if member is None and not dyn_variable:
            return False
        table_name: str | None = None
        if member is not None:
            obj = member.children[0]
            field_name = str(member.children[1])
            table_name = self._get_root_ident(obj)
            if not table_name:
                return False

        def write_elem_sql() -> None:
            # The dialect's predicate compares the element with a value of
            # the array, so it is never the first thing in the comparison.
            self._write_comparison_operand(lhs, rhs, bare_json=False)

        write_elem = ValueWriter(
            write_elem_sql,
            names_columns=self._may_name_bare_column(lhs),
            may_be_null=self._sought_may_be_null(lhs),
        )

        def write_array() -> None:
            self._visit_child(rhs)

        def write_nested_array() -> None:
            # A list held inside a JSON value is extracted as JSON, not as
            # text: a function that reads the array needs JSON.
            if member is None:
                # A dyn JSON variable: the column itself.
                self._visit_child(rhs)
                return
            self._depth += 1
            try:
                self._check_limits()
                root_node, parts = self._collect_json_chain(member)
                self._emit_json_path(
                    root_node,
                    parts,
                    root_is_column=self._is_json_variable_root(self._get_root_ident(root_node)),
                    as_json=True,
                )
            finally:
                self._depth -= 1

        # A JSON value as the element (SPEC.md, "A JSON value in a list").
        json_elem = self._is_json_value(lhs)

        def guarded(write_form: Callable[[], None]) -> None:
            if top or self._dialect.json_array_membership_is_null_safe():
                write_form()
                return
            key_list = self._json_key_list(rhs)
            if key_list is None:
                # A repeated JSON column may be NULL too, and the form over
                # it is false there (SPEC.md, "NULL list columns").
                if not (
                    self._dialect.json_column_membership_needs_guard()
                    and self._is_repeated_json_column(rhs)
                ):
                    write_form()
                    return
                self._w.write("CASE WHEN ")
                self._visit_child(rhs)
                self._w.write(" IS NOT NULL THEN ")
                write_form()
                self._w.write(" END")
                return
            self._w.write("CASE WHEN ")
            if json_elem:
                write_elem()
                self._w.write(" IS NOT NULL AND ")
            self._write_json_key_list_guard(key_list)
            self._w.write(" THEN ")
            if self._dialect.json_array_membership_needs_coalesce():
                # NULL for a list that holds a JSON null and not the value,
                # where CEL gives false (SPEC.md, "NULL columns").
                self._w.write("COALESCE(")
                write_form()
                self._w.write(", FALSE)")
            else:
                write_form()
            self._w.write(" END")

        # Flat JSON variable accessed by path (e.g. `x in context.tags`), or
        # a dyn JSON variable that is the list.
        if dyn_variable or self._is_json_variable_root(table_name):
            typed = self._concat_json_list(self._unwrap(rhs))
            if (
                not json_elem
                and typed is not None
                and typed[2] in self._dialect.json_list_native_element_types()
            ):
                # A JSON list of numbers is read as a native array of its
                # type (conformance SPEC.md, "JSON lists", JSON lists of
                # numbers): 1 = ANY(CAST(... AS BIGINT[])).
                element_type = typed[2]
                is_jsonb = typed[1]
                guarded(
                    lambda: self._dialect.write_array_membership(
                        self._w,
                        write_elem,
                        lambda: self._dialect.write_json_list_concat_operand(
                            self._w,
                            write_nested_array,
                            is_jsonb=is_jsonb,
                            element_type=element_type,
                        ),
                    )
                )
                return True
            if json_elem:
                guarded(
                    lambda: self._dialect.write_json_value_in_json_array(
                        self._w, None, write_elem, write_nested_array
                    )
                )
            else:
                guarded(
                    lambda: self._dialect.write_nested_json_array_membership(
                        self._w, write_elem, write_nested_array
                    )
                )
            return True

        if member is None or table_name is None or self._is_comprehension_var(table_name):
            return False

        first_field = self._get_first_field(obj, field_name)
        if not self._is_field_json(table_name, first_field):
            return False

        # Direct `table.field` (obj is the bare table root) or a deeper chain
        # (`table.json.key`, read as JSON). Either way the functions follow the
        # column: on PostgreSQL a jsonb_ function does not take json.
        is_jsonb = self._is_field_jsonb(table_name, first_field)
        json_func = (
            "jsonb_array_elements_text" if is_jsonb else "json_array_elements_text"
        )
        guarded(
            lambda: (
                self._dialect.write_json_value_in_json_array
                if json_elem
                else self._dialect.write_json_array_membership
            )(
                self._w,
                json_func,
                write_elem,
                write_array if self._obj_is_bare_root(obj) else write_nested_array,
            )
        )
        return True

    def _dyn_json_membership_target(
        self, rhs: Branch
    ) -> tuple[TreeT | Token, list[str], bool, bool] | None:
        """For ``v in rhs`` where ``rhs`` is a JSON value that is a map or of
        type ``dyn``: its chain (root, parts), whether the root is the JSON
        value itself (a JSON variable or loop element) rather than a table,
        and whether it is a map, whose keys alone are tested. None for a
        list whose type is known, and for anything not held in JSON (SPEC.md,
        "JSON lists", "Membership in a ``dyn`` value").

        A ``dyn`` value is a ``dyn`` variable, a key of a ``dyn`` value or of
        a JSON column, a JSON column of a row-typed variable that is not
        repeated, and an element read at a list index whose type is not
        declared. A map is a JSON variable of any other value type (a
        ``map<string, V>``), or a key of one whose values are maps."""
        node = self._unwrap_precedence(rhs)
        if not isinstance(node, Tree):
            return None
        if node.data == "ident":
            name = str(node.children[0])
            if self._is_comprehension_var(name):
                # An element of a JSON list, held as JSON: dyn.
                if name in self._json_element_vars:
                    return node, [], True, False
                return None
            if name not in self._json_variables:
                return None
            value_type = self._json_value_types.get(name)
            if value_type is None:
                return None
            return node, [], True, value_type != "dyn"
        if node.data == "member_index":
            if not self._is_json_index_chain(node) or self._json_list_element_type(node) is not None:
                return None
        elif node.data != "member_dot":
            return None
        root_node, parts = self._collect_json_chain(node)
        root = self._get_root_ident(root_node)
        if root is None or not parts:
            return None
        if self._is_json_variable_root(root):
            if self._is_comprehension_var(root):
                return root_node, parts, True, False
            value_type = self._json_value_type(root, parts)
            if value_type == "dyn":
                return root_node, parts, True, False
            if value_type is not None and value_type.startswith("map<"):
                return root_node, parts, True, True
            return None
        if self._is_comprehension_var(root) or not self._is_field_json(root, parts[0]):
            return None
        if len(parts) == 1 and (
            self._is_field_array(root, parts[0]) or self._is_repeated_json_column(node)
        ):
            return None
        self._validate_field_in_schema(root, parts[0])
        return root_node, parts, False, False

    def _write_dyn_json_membership(
        self,
        lhs: Branch,
        rhs: Branch,
        target: tuple[TreeT | Token, list[str], bool, bool],
        *,
        top: bool,
    ) -> None:
        """``lhs in rhs`` over a ``dyn`` JSON value or a map held in JSON
        (``_dyn_json_membership_target``): a ``CASE`` on its JSON type, an
        array testing its elements and an object its keys, NULL for any other
        value, at the top and everywhere else; a map its keys alone
        (``Dialect.write_dyn_json_membership``)."""
        root_node, parts, root_is_column, map_only = target
        root = self._get_root_ident(root_node)
        element_type: str | None = None
        element_test: str | None = None
        if (
            not parts
            and root is not None
            and root in self._json_element_vars
            and self._is_comprehension_var(root)
        ):
            # Membership in a loop element itself: Spark cannot tell a string
            # holding JSON text from an object or a list; SQLite tests the
            # element by its json_each type, as json_type(r.value) parses a
            # string's text. A path below the element keeps the forms the
            # suite pins (key_chains/loop_tree_in_field_field).
            if not self._dialect.supports_has_on_json_loop_element():
                raise UnsupportedDialectFeatureError(
                    "membership in an element of a JSON list in a comprehension is not"
                    " supported by this dialect",
                    f"{type(self._dialect).__name__} cannot tell a string element holding"
                    " JSON text from an object or a list",
                )
            element_type = self._dialect.element_type_expr(root)
            element_test = self._dialect.element_object_test(root)
        write_base, keys = self._json_path_base(root_node, parts, root_is_column=root_is_column)
        is_jsonb = self._json_chain_is_jsonb(root_node, parts)
        json_func = "jsonb_array_elements_text" if is_jsonb else "json_array_elements_text"

        def write_base_checked() -> None:
            self._depth += 1
            try:
                self._check_limits()
                write_base()
            finally:
                self._depth -= 1

        def write_elem_sql() -> None:
            self._write_comparison_operand(lhs, rhs, bare_json=False)

        write_elem = ValueWriter(
            write_elem_sql,
            names_columns=self._may_name_bare_column(lhs),
            may_be_null=self._sought_may_be_null(lhs),
        )
        # A JSON value as the value looked for (SPEC.md, "A JSON value in a
        # list"): the dialect's hook for it, and NULL where it is missing,
        # as CEL fails there, where a key test would be FALSE.
        json_elem = self._is_json_value(lhs)

        def write_list_form(write_array: Callable[[], None]) -> None:
            if json_elem:
                self._dialect.write_json_value_in_json_array(
                    self._w, json_func, write_elem, write_array
                )
            else:
                self._dialect.write_json_array_membership(
                    self._w, json_func, write_elem, write_array
                )

        if json_elem:
            self._w.write("CASE WHEN ")
            write_elem()
            self._w.write(" IS NOT NULL THEN ")
        self._dialect.write_dyn_json_membership(
            self._w,
            write_elem,
            write_base_checked,
            keys,
            is_jsonb,
            write_list_form,
            coalesce=not top and self._dialect.json_array_membership_needs_coalesce(),
            map_only=map_only,
            element_type=element_type,
            element_test=element_test,
        )
        if json_elem:
            self._w.write(" END")

    # json_each's columns (SQLite; DuckDB's json_each has the same).
    _JSON_EACH_COLUMNS = frozenset(
        {
            "key", "value", "type", "atom", "id", "parent", "fullkey", "path", "json", "root",
            # SQLite's table-valued functions also expose the row id
            # (checklist R).
            "rowid", "_rowid_", "oid",
        }
    )

    def _sought_may_be_null(self, tree: Branch) -> bool:
        """Whether the value ``tree`` sought by ``in`` may be SQL NULL for a
        reason other than a missing JSON value: anything but a literal and a
        JSON value, whose NULL stays NULL as CEL fails there (checklist O)."""
        node = self._unwrap(tree)
        if isinstance(node, Tree) and node.data == "literal":
            return False
        return not self._is_json_value(tree)

    def _may_name_bare_column(self, tree: Branch) -> bool:
        """Whether the SQL of ``tree`` may name, without a table, a column
        that json_each has too (``key in page``, a column ``key``): inside a
        subquery over json_each the name would be json_each's own column.
        Only a field of a table, ``t.f``, is qualified: a method on a bare
        column (``key.lowerAscii()``, ``LOWER(key)``) or a subscript of one
        still names it. One pass over ``tree``."""
        if not isinstance(tree, Tree):
            return False
        qualified: set[int] = set()
        for node in tree.iter_subtrees():
            if node.data == "member_dot" and node.children:
                inner: Branch = node.children[0]
                while isinstance(inner, Tree) and inner.data != "ident" and len(inner.children) == 1:
                    inner = inner.children[0]
                if (
                    isinstance(inner, Tree)
                    and inner.data == "ident"
                    and str(inner.children[0]) in self._schemas
                ):
                    qualified.add(id(inner))
        for node in tree.iter_subtrees():
            if node.data != "ident" or id(node) in qualified or not node.children:
                continue
            name = str(node.children[0])
            if name in self._comprehension_vars or name in self._json_variables:
                continue
            sql_name = self._column_aliases.get(name, name)
            if sql_name.lower() in self._JSON_EACH_COLUMNS:
                return True
        return False

    def _is_bare_call_membership(self, tree: Branch) -> bool:
        """Whether ``tree`` (parentheses ignored) is ``v in m`` over a map
        held in JSON that the dialect writes as one call, needing no
        parentheses under ``NOT`` (Spark's ``map_contains_key``)."""
        node = self._unwrap(tree)
        if not (isinstance(node, Tree) and node.data == "relation" and len(node.children) == 2):
            return False
        op = node.children[0]
        if not (isinstance(op, Tree) and op.data == "relation_in"):
            return False
        lhs = op.children[0]
        if self._is_json_value(lhs):
            return False
        target = self._dyn_json_membership_target(node.children[1])
        return target is not None and target[3] and self._dialect.map_key_membership_is_call()

    def _unwrap_to_member_dot(self, tree: Branch) -> TreeT | None:
        """Strip single-child grammar wrappers and return a member_dot node, if any."""
        node: TreeT | Token = tree
        while (
            isinstance(node, Tree)
            and node.data in (
                "expr", "conditionalor", "conditionaland", "relation",
                "addition", "multiplication", "unary", "member", "primary",
            )
            and len(node.children) == 1
        ):
            node = node.children[0]
        if isinstance(node, Tree) and node.data == "member_dot":
            return node
        return None

    def _obj_is_bare_root(self, obj: TreeT | Token) -> bool:
        """True if a member_dot operand unwraps to a bare identifier (the table root)."""
        node: TreeT | Token = obj
        while (
            isinstance(node, Tree)
            and node.data in ("member", "primary")
            and len(node.children) == 1
        ):
            node = node.children[0]
        return isinstance(node, Tree) and node.data == "ident"

    # ---- Arithmetic ----

    def addition(self, tree: TreeT) -> None:
        children = tree.children
        if len(children) == 1:
            self._visit_child(children[0])
            return

        if len(children) != 2:
            raise UnsupportedExpressionError(
                "unsupported addition expression",
                f"addition has {len(children)} children",
            )

        op_node = children[0]
        rhs = children[1]

        if not isinstance(op_node, Tree):
            raise UnsupportedExpressionError("unsupported addition operator")

        lhs = op_node.children[0]
        op_name = op_node.data

        other = _concat_without_empty_literal(tree)
        if other is not None:
            # l + [] is l: PostgreSQL cannot type ARRAY[] (conformance
            # SPEC.md, "NULL lists in a concatenation").
            self._visit_child(other)
            return

        if op_name == "addition_add":
            # Check for timestamp/duration arithmetic FIRST (before string concat,
            # since temporal functions like timestamp("...") contain string literals)
            if self._is_timestamp_or_duration_context(lhs, rhs):
                # Normalize order: timestamp/date first, duration/interval second
                if self._is_duration_expression(lhs) and not self._is_duration_expression(rhs):
                    self._write_temporal_arithmetic("+", rhs, lhs)
                else:
                    self._write_temporal_arithmetic("+", lhs, rhs)
                return
            # List concatenation: a list literal, a list column, or a call
            # that gives a list. Checked before strings, as a list literal
            # may hold string literals.
            if self._is_array_expression(lhs) or self._is_array_expression(rhs):
                self._write_list_concat(tree, lhs, rhs)
                return
            # Check for string concatenation (only pure string contexts)
            if self._is_string_operand(lhs) or self._is_string_operand(rhs):
                self._dialect.write_string_concat(
                    self._w,
                    lambda: self._write_json_safe_operand(
                        lhs, lambda: self._visit_child(lhs), bare_json=False
                    ),
                    lambda: self._write_concat_right_operand(rhs),
                )
                return
            self._visit_arithmetic_operand(self._left_sum(lhs), other=rhs)
            self._w.write(" + ")
            self._visit_arithmetic_operand(rhs, other=lhs)
        elif op_name == "addition_sub":
            # The difference of two timestamps is a duration (conformance
            # SPEC.md, "Durations outside timestamp arithmetic"). A timestamp
            # shifted by a duration is a timestamp, so ``updated_at -
            # (created_at + duration("1h"))`` is one too. Decided from the
            # two timestamp checks alone: ``_is_duration_expression`` would
            # find the duration inside the shifted timestamp.
            if self._is_timestamp_expression(lhs) and self._is_timestamp_expression(rhs):
                self._dialect.write_timestamp_difference(
                    self._w,
                    lambda: self._visit_child(lhs),
                    lambda: self._visit_child(rhs),
                )
                return
            # Check for timestamp arithmetic
            if self._is_timestamp_or_duration_context(lhs, rhs):
                self._write_temporal_arithmetic("-", lhs, rhs)
                return
            self._visit_arithmetic_operand(self._left_sum(lhs), other=rhs)
            self._w.write(" - ")
            self._visit_arithmetic_operand(rhs, other=lhs)
        else:
            raise UnsupportedExpressionError(
                "unsupported addition operator",
                f"unknown addition operator: {op_name}",
            )

    def _conditional_in_parens(self, tree: Branch) -> Branch | None:
        """The conditional ``c ? a : b`` that ``tree`` holds in parentheses,
        or None."""
        node = self._unwrap_precedence(tree)
        if not (isinstance(node, Tree) and node.data == "paren_expr" and len(node.children) == 1):
            return None
        inner = self._unwrap(node)
        if isinstance(inner, Tree) and inner.data == "expr" and len(inner.children) == 3:
            return inner
        return None

    def _left_sum(self, lhs: Branch) -> Branch:
        """The left operand of a numeric ``+`` or ``-``, without the
        parentheses of a sum or difference in it: ``(age + 1) + 1`` is ``age
        + 1 + 1``, as ``+`` and ``-`` group to the left (conformance SPEC.md,
        "Limits"). Any other operand is returned as it is."""
        node = self._unwrap_precedence(lhs)
        if not (isinstance(node, Tree) and node.data == "paren_expr" and len(node.children) == 1):
            return lhs
        inner = self._unwrap_precedence(node.children[0])
        if isinstance(inner, Tree) and inner.data == "addition" and len(inner.children) == 2:
            return inner
        return lhs

    # Calls whose result is a string, and calls whose result is not, whatever
    # their arguments: ``duration("90m").getMinutes()`` is an int although a
    # string literal is in it. A call in neither set (a function this
    # converter does not know) is a string where its arguments hold one.
    _STRING_RESULT_FUNCTIONS = frozenset({"string"})
    _STRING_RESULT_METHODS = frozenset(
        {"lowerAscii", "upperAscii", "trim", "replace", "substring", "charAt",
         "format", "join", "reverse"}
    )
    _NON_STRING_RESULT_FUNCTIONS = frozenset(
        {"has", "size", "matches", "bool", "bytes", "double", "int", "uint",
         "timestamp", "duration", "interval", "date", "time", "datetime",
         "current_date", "current_datetime"}
    )
    _NON_STRING_RESULT_METHODS = frozenset(
        {"contains", "startsWith", "endsWith", "matches", "size", "indexOf",
         "lastIndexOf", "split", "all", "exists", "exists_one", "map", "filter"}
    )

    def _is_string_operand(self, tree: Branch, scope: _Scope = frozenset()) -> bool:
        """True if the operand ``tree`` of ``+`` is a string, so the ``+`` is
        string concatenation (conformance SPEC.md, "Addition and
        concatenation"): a string literal, ``string(...)``, a call that gives
        a string, a column declared as a string, a value of a JSON variable
        declared as string (``page: map<string,string>``, ``doc:
        map<string,list<string>>``), or a concatenation, a conditional or an
        index of a list holding one. A call whose result is not a string, a
        comparison, a logical operator and an arithmetic operator other than
        ``+`` are never one, whatever their operands hold.

        ``scope`` holds the iteration variables of the comprehensions whose
        body is being read, each with ``"string"`` where it ranges over
        strings: such a variable shadows a JSON variable or a column of its
        name. Iterative, and memoized with every node a walk found not to be
        a string, so that the inference stays linear in the tree."""
        key_scope = (scope, frozenset(self._comprehension_vars))
        root_key = (id(tree), 0, key_scope)
        cached = self._string_memo.get(root_key)
        if cached is not None:
            return cached
        seen: list[Branch] = []
        pending: list[Branch] = [tree]
        while pending:
            node = pending.pop()
            if isinstance(node, Tree):
                cached = self._string_memo.get((id(node), 0, key_scope))
                if cached is False:
                    continue
                if cached is True:
                    self._string_memo[root_key] = True
                    return True
            seen.append(node)
            if self._is_string_node(node, scope, pending):
                self._string_memo[root_key] = True
                return True
        for node in seen:
            if isinstance(node, Tree):
                self._string_memo[(id(node), 0, key_scope)] = False
        return False

    def _is_string_node(self, node: Branch, scope: _Scope, pending: list[Branch]) -> bool:
        """One step of ``_is_string_operand``: True if ``node`` is a string by
        itself; otherwise the nodes that decide are pushed on ``pending``."""
        if isinstance(node, Token):
            return _is_string_token(node)
        data = node.data
        children = node.children
        if data == "literal":
            tok = children[0] if children else None
            return isinstance(tok, Token) and _is_string_token(tok)
        if data in ("relation", "conditionalor", "conditionaland", "unary",
                    "multiplication") and len(children) == 2:
            # A comparison, a logical operator, ! or unary -, or * / %.
            return False
        if data in ("list_lit", "map_lit"):
            # A list or a map, whatever it holds.
            return False
        if data == "expr" and len(children) == 3:
            # c ? a : b is a string where a branch is one.
            pending.extend(children[1:])
            return False
        if data == "addition" and len(children) == 2:
            op = children[0]
            if isinstance(op, Tree) and op.data == "addition_add":
                pending.extend((op.children[0], children[1]))
            return False
        if data == "ident":
            name = str(children[0])
            bound = dict(scope)
            if name in bound:
                return bound[name] == "string"
            return self._is_string_column(node)
        if data == "ident_arg":
            name = str(children[0])
            if name in self._STRING_RESULT_FUNCTIONS:
                return True
            if name in self._NON_STRING_RESULT_FUNCTIONS:
                return False
            pending.extend(children[1:])
            return False
        if data == "member_dot_arg":
            method = str(children[1])
            if method in self._STRING_RESULT_METHODS:
                return True
            if method in self._NON_STRING_RESULT_METHODS or method in self._ACCESSOR_PARTS:
                return False
            pending.extend(children)
            return False
        if data in ("member_dot", "member_index"):
            root = self._get_root_ident(node)
            shadowed = root is not None and root in dict(scope)
            if not shadowed and self._is_json_string_access(node):
                return True
            if data == "member_index":
                # l[0] or m["k"]: a string where the container's elements
                # (or a map literal's values) are strings. The type of the
                # container itself (a list) and the index do not count.
                return self._has_string_elements(children[0], scope)
            if not shadowed and self._is_string_column(node):
                return True
            if shadowed:
                return False
        pending.extend(children)
        return False

    def _is_string_column(self, node: TreeT) -> bool:
        """Whether ``node``, ``name`` or ``table.field``, is a column declared
        as a string (not a list, not JSON)."""
        if node.data == "ident" and str(node.children[0]) in self._json_variables:
            return False
        declared = self._declared_type(node)
        if declared not in self._STRING_COLUMN_TYPES:
            return False
        found = self._list_field(node)
        return found is None or not (found.repeated or found.is_json or found.is_jsonb)

    def _has_string_elements(
        self, tree: Branch, scope: _Scope = frozenset(), levels: int = 1
    ) -> bool:
        """True if ``tree`` is a list whose elements, ``levels`` lists deep,
        are strings, or a map literal whose values are: ``split()``, a list
        literal holding a string (``[["a"]]`` two deep), a list column (or a
        repeated JSON column, or a JSON variable's list) declared with a text
        element type, ``filter()`` of one, ``map()`` whose result is a string
        (its iteration variable shadowing, and typed by its list's elements),
        an index of a list of lists holding one, a concatenation or a
        conditional branch holding one. ``scope`` is as for
        ``_is_string_operand``. Iterative over chains of ``filter()``,
        ``map()`` and indexes."""
        key_scope = (scope, frozenset(self._comprehension_vars))
        root_key = (id(tree), levels, key_scope)
        cached = self._string_memo.get(root_key)
        if cached is not None:
            return cached
        result = False
        pending: list[tuple[Branch, int]] = [(tree, levels)]
        while pending and not result:
            raw, depth = pending.pop()
            node = self._unwrap(raw)
            if not isinstance(node, Tree):
                continue
            data = node.data
            children = node.children
            if data == "list_lit":
                elements = _children(children[0] if children else None)
                if depth == 1:
                    result = any(self._is_string_operand(e, scope) for e in elements)
                else:
                    pending.extend((e, depth - 1) for e in elements)
            elif data == "map_lit":
                values = _children(children[0] if children else None)[1::2]
                if depth == 1:
                    result = any(self._is_string_operand(v, scope) for v in values)
                else:
                    pending.extend((v, depth - 1) for v in values)
            elif data == "member_index":
                pending.append((children[0], depth + 1))
            elif data == "member_dot_arg" and len(children) > 1:
                method = str(children[1])
                args = _children(children[2] if len(children) > 2 else None)
                if method == "split":
                    result = depth == 1
                elif method == "filter" and len(args) == 2:
                    pending.append((children[0], depth))
                elif method == "map" and len(args) in (2, 3):
                    iter_var = self._get_ident_name(args[0])
                    body = self._unwrap(args[-1])
                    if (
                        isinstance(body, Tree)
                        and body.data == "ident"
                        and str(body.children[0]) == iter_var
                    ):
                        # map(x, x) keeps its list's elements.
                        pending.append((children[0], depth))
                        continue
                    element = (
                        "string" if self._has_string_elements(children[0], scope) else None
                    )
                    inner = frozenset(
                        {**{k: v for k, v in scope if k != iter_var}, iter_var: element}.items()
                    )
                    if depth == 1:
                        result = self._is_string_operand(body, inner)
                    else:
                        result = self._has_string_elements(body, inner, depth - 1)
            elif data in ("ident", "member_dot"):
                root = self._get_root_ident(node)
                if root is not None and root in dict(scope):
                    continue
                result = self._list_type_has_strings(self._declared_list_type(node), depth)
            elif data == "expr" and len(children) == 3:
                pending.extend((c, depth) for c in children[1:])
            elif data == "addition" and len(children) == 2:
                op = children[0]
                if isinstance(op, Tree) and op.data == "addition_add":
                    pending.extend(((op.children[0], depth), (children[1], depth)))
        self._string_memo[root_key] = result
        return result

    def _declared_list_type(self, node: TreeT) -> str | None:
        """The declared CEL type of the list ``node`` names (``list<string>``,
        ``list<list<string>>``): a list column, or a JSON variable's list
        value (``doc.labels`` for ``doc: map<string,list<string>>``)."""
        found = self._list_field(node)
        if found is not None and found.repeated:
            element = _cel_element_type(found.element_type)
            if element:
                return f"list<{element}>"
            declared = _normalize_type(found.type or "")
            if declared.startswith("list<"):
                return declared
            if declared in self._STRING_COLUMN_TYPES:
                return "list<string>"
            return None
        if node.data == "member_dot":
            root_node, parts = self._collect_json_chain(node)
            root = self._get_root_ident(root_node)
            if root is not None and self._is_json_variable_root(root):
                return self._json_value_type(root, parts)
        return None

    @staticmethod
    def _list_type_has_strings(list_type: str | None, levels: int) -> bool:
        """Whether ``levels`` lists deep in the type ``list_type`` are
        strings: ``list<list<string>>`` two deep."""
        t = (list_type or "").replace(" ", "")
        for _ in range(levels):
            if not (t.startswith("list<") and t.endswith(">")):
                return False
            t = t[len("list<") : -1]
        return t in ("string", "text")

    def _list_field(self, node: TreeT) -> FieldSchema | None:
        """The schema field an identifier or ``table.field`` names, or None
        (an iteration variable or a JSON variable is none)."""
        if node.data == "ident":
            name = str(node.children[0])
            if self._is_comprehension_var(name) or name in self._json_variables:
                return None
            for schema in self._schemas.values():
                found = schema.find_field(name)
                if found is not None:
                    return found
            return None
        found = self._object_path_field(node)
        if found is None:
            obj = node.children[0]
            table = self._get_root_ident(obj)
            if table and self._obj_is_bare_root(obj):
                table_schema = self._schemas.get(table)
                if table_schema is not None:
                    found = table_schema.find_field(str(node.children[1]))
        return found

    def _is_json_string_access(self, node: TreeT) -> bool:
        """True if ``node`` is a value of a JSON variable declared as a string:
        ``page.title`` for ``page: map<string,string>``, or ``doc.labels[0]``
        for ``doc: map<string,list<string>>``."""
        if self._json_list_element_type(node) == "string":
            return True
        root_node, parts = self._collect_json_chain(node)
        root = self._get_root_ident(root_node)
        return (
            root is not None
            and not self._is_comprehension_var(root)
            and self._is_json_variable_root(root)
            and self._json_value_type(root, parts) == "string"
        )

    def _write_list_concat(self, tree: TreeT, lhs: Branch, rhs: Branch) -> None:
        """``a + b`` of lists. Where the dialect's concatenation takes a NULL
        list as an empty one (PostgreSQL), it is ``CASE WHEN T(a) AND T(b)
        THEN a || b END``, with the NULL test of each list
        (``_list_null_test``) and an operand with none left out (conformance
        SPEC.md, "NULL lists in a concatenation"). A concatenation that is an
        operand of a guarded one is covered by its guard and takes none."""
        guarded = (
            self._dialect.list_concat_needs_null_guard()
            and id(tree) not in self._guarded_concats
        )
        tests = (
            [t for t in (self._list_null_test(lhs), self._list_null_test(rhs)) if t is not None]
            if guarded
            else []
        )
        if tests:
            for operand in (lhs, rhs):
                inner = self._unwrap(operand)
                if self._is_list_concatenation(inner):
                    self._guarded_concats.add(id(inner))
            self._w.write("CASE WHEN ")
            for i, test in enumerate(tests):
                if i:
                    self._w.write(" AND ")
                test()
            self._w.write(" THEN ")
        self._dialect.write_list_concat(
            self._w,
            lambda: self._write_concat_list_operand(lhs),
            lambda: self._write_concat_list_operand(rhs),
        )
        if tests:
            self._w.write(" END")

    @staticmethod
    def _list_macro_source(node: Branch) -> Branch | None:
        """For ``L.map(...)`` or ``L.filter(...)`` (``node`` unwrapped), and a
        chain of them, the list ``L`` they start from, unwrapped; else None."""
        source: Branch | None = None
        while (
            isinstance(node, Tree)
            and node.data == "member_dot_arg"
            and len(node.children) > 1
            and str(node.children[1]) in ("map", "filter")
        ):
            source = node = Converter._unwrap(node.children[0])
        return source

    def _list_null_test(self, tree: Branch) -> Callable[[], None] | None:
        """The NULL test ``T(l)`` of a list (conformance SPEC.md, "NULL
        lists in a concatenation"): a writer of a condition TRUE where ``l``
        is not NULL in CEL and NULL or FALSE where it is, or None where ``l``
        needs none. None for a literal list; ``T(r)`` for ``map()`` or
        ``filter()`` of ``r``; ``T(a) AND T(b)`` for ``a + b``; for ``c ? a :
        b``, ``c IS NOT NULL`` when neither branch has a test, else ``CASE c
        WHEN TRUE THEN T(a) WHEN FALSE THEN T(b) END``; ``<l> IS NOT NULL``
        for a list that may be NULL (``_null_list_guard``), none for a list
        column where the dialect stores no NULL list (BigQuery). Each node is
        read once per level."""
        node = self._unwrap(tree)
        if _tree_is_list_literal(node):
            return None
        source = self._list_macro_source(node)
        if source is not None:
            return self._list_null_test(source)
        if self._is_list_concatenation(node):
            assert isinstance(node, Tree)
            op_node, rhs = node.children
            assert isinstance(op_node, Tree)
            tests = [
                t
                for t in (
                    self._list_null_test(op_node.children[0]),
                    self._list_null_test(rhs),
                )
                if t is not None
            ]
            if not tests:
                return None
            if len(tests) == 1:
                return tests[0]

            def write_both() -> None:
                for i, test in enumerate(tests):
                    if i:
                        self._w.write(" AND ")
                    test()

            return write_both
        if isinstance(node, Tree) and node.data == "expr" and len(node.children) == 3:
            cond, when_true, when_false = node.children
            test_a = self._list_null_test(when_true)
            test_b = self._list_null_test(when_false)

            def write_condition() -> None:
                self._value_depth += 1
                try:
                    self._case_conditions.add(id(self._unwrap(cond)))
                    self._visit_predicate(cond)
                finally:
                    self._value_depth -= 1

            if test_a is None and test_b is None:
                def write_condition_test() -> None:
                    simple = self._has_no_failure_test(cond)
                    if not simple:
                        self._w.write("(")
                    write_condition()
                    if not simple:
                        self._w.write(")")
                    self._w.write(" IS NOT NULL")

                return write_condition_test

            def write_case() -> None:
                self._w.write("CASE ")
                write_condition()
                self._w.write(" WHEN TRUE THEN ")
                (test_a or (lambda: self._w.write("TRUE")))()
                self._w.write(" WHEN FALSE THEN ")
                (test_b or (lambda: self._w.write("TRUE")))()
                self._w.write(" END")

            return write_case
        return self._null_list_guard(node, for_size=True)

    def _write_concat_list_operand(self, tree: Branch) -> None:
        """An operand of list concatenation.

        Where the dialect guards one in place
        (``Dialect.guards_list_concat_operands_in_place``: MySQL, DuckDB), the
        result of ``map()`` or ``filter()`` written as a subquery, which is
        an empty list where the list it reads is NULL, is ``CASE WHEN T(r)
        THEN <result> END``, and on MySQL its result is ``COALESCE(<result>,
        JSON_ARRAY())`` (``Dialect.write_empty_list_result``), as
        JSON_ARRAYAGG over no rows is NULL. So is such a branch of a
        conditional operand (conformance SPEC.md, "NULL lists in a
        concatenation"). Where the concatenation is a function call
        (``Dialect.list_concat_is_call``: MySQL), the operand is an argument
        and takes no parentheses of its own.

        A list held in JSON (a repeated JSON column, a list read from a JSON
        key) is converted to the dialect's native list
        (``Dialect.write_json_list_concat_operand``)."""
        node = self._unwrap(tree)
        json_list = self._concat_json_list(node)
        if json_list is not None:
            write_json, is_jsonb, element_type = json_list
            makes_text = self._dialect.json_list_concat_makes_text_elements()
            if makes_text and (
                self._is_dyn_json_variable(node) or self._is_untyped_json_column(node)
            ):
                # A dyn variable's list, or a repeated JSON column's with no
                # element_type, has no type for a native array (conformance
                # SPEC.md, "JSON lists", JSON lists of numbers).
                raise UnsupportedDialectFeatureError(
                    "a JSON list whose element type is not declared cannot be"
                    " concatenated",
                    f"{type(self._dialect).__name__} reads a JSON list in a"
                    " concatenation as a native array, and its elements have no"
                    " declared type",
                )
            native = element_type in self._dialect.json_list_native_element_types()
            if makes_text and not native and element_type not in ("string", "dyn"):
                # The elements come out as text, which joins no list of
                # numbers (text[] || integer[] on PostgreSQL).
                raise UnsupportedDialectFeatureError(
                    "a list held in JSON whose elements are not strings cannot be"
                    " concatenated",
                    f"{type(self._dialect).__name__} reads the elements of a JSON list"
                    f" as text; its elements are {element_type}",
                )
            # On DuckDB a list read from a JSON key is parenthesized as an
            # operand of ||: (CAST(doc->'labels' AS VARCHAR[])) || ['z'].
            parens = (
                self._dialect.json_key_list_concat_operand_needs_parentheses()
                and self._json_key_list(node) is not None
            )
            if parens:
                self._w.write("(")
            self._dialect.write_json_list_concat_operand(
                self._w,
                write_json,
                is_jsonb=is_jsonb,
                element_type=element_type if native else "string",
            )
            if parens:
                self._w.write(")")
            return
        in_place = self._dialect.guards_list_concat_operands_in_place()
        if in_place and isinstance(node, Tree) and node.data == "expr" and len(node.children) == 3:
            cond, when_true, when_false = node.children
            if any(
                self._list_macro_source(self._unwrap(branch)) is not None
                for branch in (when_true, when_false)
            ):
                parens = not self._dialect.list_concat_is_call()
                if parens:
                    self._w.write("(")
                self._value_depth += 1
                try:
                    self._case_conditions.add(id(self._unwrap(cond)))
                    self._w.write("CASE ")
                    self._visit_predicate(cond)
                    self._w.write(" WHEN TRUE THEN ")
                    self._write_concat_list_operand(when_true)
                    self._w.write(" WHEN FALSE THEN ")
                    self._write_concat_list_operand(when_false)
                    self._w.write(" END")
                finally:
                    self._value_depth -= 1
                if parens:
                    self._w.write(")")
                return
        source = (
            self._list_macro_source(node)
            if in_place and not self._dialect.comprehensions_as_lambdas()
            else None
        )
        if source is None:
            self._visit_child(node if self._dialect.list_concat_is_call() else tree)
            return
        test = self._list_null_test(source)
        if test is not None:
            self._w.write("CASE WHEN ")
            test()
            self._w.write(" THEN ")
        self._dialect.write_empty_list_result(self._w, lambda: self._visit_child(tree))
        if test is not None:
            self._w.write(" END")

    _STRING_COLUMN_TYPES = _TEXT_FAMILY
    _JSON_COLUMN_TYPES = frozenset({"", "json", "jsonb", "dyn"})

    def _concat_json_list(
        self, node: Branch
    ) -> tuple[Callable[[], None], bool, str] | None:
        """For a list held in JSON (``node`` unwrapped) as an operand of list
        concatenation: a function that writes it as JSON, whether it is jsonb
        on PostgreSQL, and the CEL type of its elements (``string``, ``dyn``,
        ``int`` ...). A repeated JSON column named by itself (``notes``) is
        one, as ``table.notes`` is. None for anything else."""
        if self._is_dyn_json_variable(node):
            source = self._json_array_source(node)
            assert source is not None
            write_variable, variable_jsonb = source
            return lambda: write_variable(True), variable_jsonb, "dyn"
        if isinstance(node, Tree) and node.data == "ident":
            name = str(node.children[0])
            if self._is_comprehension_var(name) or name in self._json_variables:
                return None
            found: FieldSchema | None = None
            for schema in self._schemas.values():
                found = schema.find_field(name)
                if found is not None:
                    break
            if found is None or not found.repeated or not (found.is_json or found.is_jsonb):
                return None
            field = found

            def write_ident() -> None:
                self._visit_child(node)

            is_jsonb = field.is_jsonb
            return write_ident, is_jsonb, self._column_element_type(field)
        source = self._json_array_source(node, require_list=True)
        if source is None:
            return None
        write_array, is_jsonb = source
        assert isinstance(node, Tree)
        root_node, parts = self._collect_json_chain(node)
        root = self._get_root_ident(root_node)
        element_type = "dyn"
        if root is not None and self._is_json_variable_root(root):
            value_type = (self._json_value_type(root, parts) or "dyn").replace(" ", "")
            if value_type.startswith("list<") and value_type.endswith(">"):
                element_type = value_type[len("list<"):-1]
        elif root is not None and len(parts) == 1:
            field_schema = self._schemas.get(root)
            column = field_schema.find_field(parts[0]) if field_schema else None
            if column is not None:
                element_type = self._column_element_type(column)
        return lambda: write_array(True), is_jsonb, element_type

    def _is_untyped_json_column(self, node: Branch) -> bool:
        """Whether ``node`` names a repeated JSON column (``keywords``,
        ``product.keywords``) whose schema gives no ``element_type``."""
        if not isinstance(node, Tree) or node.data not in ("ident", "member_dot"):
            return False
        found = self._list_field(node)
        return (
            found is not None
            and found.repeated
            and (found.is_json or found.is_jsonb)
            and not found.element_type.strip()
            and not found.schema
        )

    def _column_element_type(self, field: FieldSchema) -> str:
        """The CEL type of an element of a repeated JSON column, read from its
        ``element_type``: ``string`` for a text type, ``dyn`` for none or a
        JSON type, else the declared type."""
        element = _cel_element_type(field.element_type)
        if element in self._JSON_COLUMN_TYPES:
            return "dyn"
        return element

    def _write_concat_right_operand(self, rhs: Branch) -> None:
        """The right operand of string concatenation. A JSON access there is
        parenthesized where the dialect reads ``a || j->>'k'`` as
        ``(a || j)->>'k'`` (PostgreSQL)."""
        if self._dialect.json_concat_right_operand_needs_parentheses() and (
            self._json_access_steps(rhs) > 0
            or (self._is_json_list_index(rhs) and not self._is_json_number_access(rhs))
        ):
            self._w.write("(")
            self._visit_child(rhs)
            self._w.write(")")
            return
        self._write_json_safe_operand(rhs, lambda: self._visit_child(rhs), bare_json=False)

    def addition_add(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    def addition_sub(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    def multiplication(self, tree: TreeT) -> None:
        children = tree.children
        if len(children) == 1:
            self._visit_child(children[0])
            return

        if len(children) != 2:
            raise UnsupportedExpressionError(
                "unsupported multiplication expression",
                f"multiplication has {len(children)} children",
            )

        op_node = children[0]
        rhs = children[1]

        if not isinstance(op_node, Tree):
            raise UnsupportedExpressionError("unsupported multiplication operator")

        lhs = op_node.children[0]
        op_name = op_node.data

        if op_name == "multiplication_mul":
            self._visit_arithmetic_operand(lhs, tight=True)
            self._w.write(" * ")
            self._visit_arithmetic_operand(rhs, tight=True)
        elif op_name == "multiplication_div" and not (
            self._is_int_expression(lhs) or self._is_int_expression(rhs)
        ):
            # Division of doubles: CEL has no arithmetic between an int and a
            # double, so one int operand makes it integer division.
            self._visit_arithmetic_operand(lhs, tight=True)
            self._w.write(" / ")
            self._visit_arithmetic_operand(rhs, tight=True)
        elif op_name in ("multiplication_div", "multiplication_mod"):
            self._write_int_division(lhs, rhs, modulo=op_name == "multiplication_mod")
        else:
            raise UnsupportedExpressionError(
                "unsupported multiplication operator",
                f"unknown multiplication operator: {op_name}",
            )

    def _write_int_division(self, lhs: Branch, rhs: Branch, *, modulo: bool) -> None:
        """CEL's ``/`` between two ints, or ``%``, in the dialect's form that
        truncates toward zero (``int_division_operator``, ``modulo_operator``;
        conformance SPEC.md, "Integer division").

        A literal 0 divisor fails, as CEL does on every row. Any divisor but
        an int literal is ``NULLIF(d, 0)``, NULL where CEL fails. A JSON int
        in either operand, at any depth of its arithmetic, is cast to the
        dialect's integer type (``_json_int_cast``), and so is an accessor in
        an operand of ``/`` where its SQL is not an integer
        (``_accessor_int_cast``): ``/`` truncates whatever SQL type its int
        operands have.
        """
        divisor = self._int_literal_value(rhs)
        if divisor == 0:
            raise InvalidArgumentsError(
                "division by zero",
                "the divisor of / or % is the literal 0",
            )
        if modulo:
            operator = self._dialect.modulo_operator()
        elif self._holds_json_uint(lhs) or self._holds_json_uint(rhs):
            operator = self._dialect.uint_division_operator()
        else:
            operator = self._dialect.int_division_operator()
        saved = self._json_int_cast
        saved_accessor = self._accessor_int_cast
        saved_duration = self._duration_int_cast
        self._json_int_cast = True
        self._duration_int_cast = True
        if not modulo and not self._dialect.accessor_is_integer():
            self._accessor_int_cast = True
        try:
            if operator is None:
                self._w.write("MOD(" if modulo else "DIV(")
                self._write_division_argument(lhs)
                self._w.write(", ")
            else:
                self._visit_arithmetic_operand(lhs, tight=True)
                self._w.write(f" {operator} ")
            if divisor is not None:
                if operator is None:
                    self._write_division_argument(rhs)
                else:
                    self._visit_arithmetic_operand(rhs, tight=True)
            else:
                self._w.write("NULLIF(")
                self._write_division_argument(rhs)
                self._w.write(", 0)")
            if operator is None:
                self._w.write(")")
        finally:
            self._json_int_cast = saved
            self._accessor_int_cast = saved_accessor
            self._duration_int_cast = saved_duration

    def _holds_json_uint(self, tree: Branch) -> bool:
        """Whether ``tree`` is a JSON uint (``_is_json_uint_access``) or
        arithmetic that keeps one's exact type, ``+``, ``-``, ``*``, ``/``
        or ``%`` with one in an operand (conformance SPEC.md, "JSON uints",
        through arithmetic). Iterative."""
        pending: list[Branch] = [tree]
        while pending:
            node = self._unwrap(pending.pop())
            if self._is_json_uint_access(node):
                return True
            if (
                isinstance(node, Tree)
                and node.data in ("addition", "multiplication")
                and len(node.children) == 2
                and isinstance(node.children[0], Tree)
            ):
                pending.extend((node.children[0].children[0], node.children[1]))
        return False

    def _is_json_uint_access(self, tree: Branch) -> bool:
        """Whether ``tree`` (parentheses ignored) is a value of a
        ``map<string,uint>`` variable, written by ``write_json_uint``."""
        node = self._unwrap(tree)
        element_type = self._json_element_number_type(node)
        if element_type is not None:
            return element_type == "uint"
        if not self._is_json_number_access(node):
            return False
        assert isinstance(node, Tree)
        root_node, parts = self._collect_json_chain(node)
        root = self._get_root_ident(root_node)
        return root is not None and self._json_value_type(root, parts) == "uint"

    def _write_division_argument(self, tree: Branch) -> None:
        """An operand of ``/`` or ``%`` written as a function argument
        (``DIV(a, b)``, ``MOD(a, b)``, ``NULLIF(d, 0)``): without parentheses
        of its own, a JSON value read as text made a number."""
        node = self._unwrap(tree)
        if self._is_json_text_access(node):
            self._write_as_json_number(node)
        else:
            self._visit_child(node)

    @classmethod
    def _int_literal_value(cls, tree: Branch) -> int | None:
        """The value of ``tree`` if it is an int or uint literal, or the
        negation of one; otherwise None."""
        node = cls._unwrap(tree)
        sign = 1
        if cls._is_unary_minus(node):
            assert isinstance(node, Tree)
            sign = -1
            node = cls._unwrap(node.children[1])
        token = _get_literal_token(node)
        if token is None or not (_is_int_token(token) or _is_uint_token(token)):
            return None
        text = str(token).rstrip("uU")
        try:
            return sign * int(text, 0)
        except ValueError:
            return None

    def multiplication_mul(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    def multiplication_div(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    def multiplication_mod(self, tree: TreeT) -> None:
        self._visit_child(tree.children[0])

    # ---- Unary ----

    def unary(self, tree: TreeT) -> None:
        children = tree.children
        if len(children) == 1:
            self._visit_child(children[0])
            return

        if len(children) == 2:
            op_node = children[0]
            operand = children[1]
            if isinstance(op_node, Tree):
                if op_node.data == "unary_not":
                    if self._dialect.pushes_negation_down():
                        self._visit_negated(operand, in_and=id(tree) in self._and_operands)
                        return
                    self._not_operands.add(id(self._unwrap_precedence(operand)))
                    if self._is_top(tree):
                        self._top_not_operands.add(id(self._unwrap(operand)))
                    self._w.write("NOT ")
                    self._visit_predicate(operand)
                    return
                elif op_node.data == "unary_neg":
                    # A negative number literal is a literal token, never
                    # a unary_neg node.
                    self._dialect.write_unary_minus(
                        self._w, lambda: self._visit_arithmetic_operand(operand, tight=True)
                    )
                    return

        raise UnsupportedExpressionError(
            "unsupported unary expression",
            f"unary has {len(children)} children",
        )

    def unary_not(self, tree: TreeT) -> None:
        pass  # Handled by unary()

    # ---- Negation pushed down to the leaves ----

    def _visit_negated(self, tree: Branch, *, in_and: bool) -> None:
        """Write the negation of the predicate ``tree`` where the dialect
        ``pushes_negation_down()``: De Morgan's laws for ``AND``/``OR``, the
        inverse operator for a comparison, and the dialect's negated form for
        the other leaves it knows (conformance SPEC.md, "OpenSearch",
        "Negation"). ``in_and`` is True when the result is an operand of
        ``AND``, where a disjunction is put in parentheses. Anything else
        raises ``UnsupportedDialectFeatureError``.
        """
        self._depth += 1
        try:
            self._check_limits()
            self._write_negated(tree, in_and=in_and)
        finally:
            self._depth -= 1

    def _write_negated(self, tree: Branch, *, in_and: bool) -> None:
        if self._is_json_value_in_empty_list(tree):
            # !(x in []) fails in CEL only where x is missing: x IS NOT NULL.
            # A dyn value may be JSON null, which no field test tells from a
            # missing key (SPEC.md, "Missing keys and JSON null").
            node = self._unwrap(tree)
            assert isinstance(node, Tree) and isinstance(node.children[0], Tree)
            value = node.children[0].children[0]
            if self._is_json_text_access(value):
                raise UnsupportedDialectFeatureError(
                    "this negation is not supported by this dialect",
                    f"{type(self._dialect).__name__} cannot tell a JSON null from a "
                    "missing key",
                )
            self._write_comparison_operand(value, node.children[1], bare_json=False)
            self._w.write(" IS NOT NULL")
            return
        constant = self._constant_condition(tree)
        if constant is not None:
            # A constant is negated as the other constant.
            self._dialect.write_constant_condition(self._w, not constant)
            return
        node = self._unwrap(tree)
        if isinstance(node, Tree) and len(node.children) == 2:
            first = node.children[0]
            if node.data == "unary" and isinstance(first, Tree) and first.data == "unary_not":
                # NOT NOT a is a. Parentheses around a are dropped, as in the
                # other operands of a pushed-down negation, except for a
                # disjunction that is an operand of AND.
                operand = self._unwrap(node.children[1])
                parens = (
                    in_and
                    and isinstance(operand, Tree)
                    and operand.data == "conditionalor"
                    and len(operand.children) == 2
                )
                if parens:
                    self._w.write("(")
                self._visit_predicate(operand)
                if parens:
                    self._w.write(")")
                return
            if node.data == "conditionaland":
                # NOT (a AND b) is NOT a OR NOT b.
                if in_and:
                    self._w.write("(")
                self._visit_negated(node.children[0], in_and=False)
                self._w.write(" OR ")
                self._visit_negated(node.children[1], in_and=False)
                if in_and:
                    self._w.write(")")
                return
            if node.data == "conditionalor":
                # NOT (a OR b) is NOT a AND NOT b.
                self._visit_negated(node.children[0], in_and=True)
                self._w.write(" AND ")
                self._visit_negated(node.children[1], in_and=True)
                return
            if node.data == "relation":
                self._write_relation(node, negated=True)
                return
        if self._is_boolean_field(node):
            self._dialect.write_bool_comparison(
                self._w, lambda: self._visit_child(node), False, is_not=False
            )
            return
        if isinstance(node, Tree) and node.data == "member_dot_arg" and len(node.children) > 1:
            obj = node.children[0]
            method = str(node.children[1])
            args = _children(node.children[2] if len(node.children) > 2 else None)
            if method == "contains":
                self._visit_contains(obj, args, negated=True)
                return
            if method == "startsWith":
                self._visit_starts_with(obj, args, negated=True)
                return
            if method == "endsWith":
                self._visit_ends_with(obj, args, negated=True)
                return
            if method == "matches":
                if len(args) != 1:
                    raise InvalidArgumentsError("matches() requires exactly 1 argument")
                self._visit_matches_func(obj, args[0], negated=True)
                return
            if method == "exists":
                self._visit_comprehension(
                    obj, "exists", args, negated=True, value=self._value_depth > 0
                )
                return
        if (
            isinstance(node, Tree)
            and node.data == "ident_arg"
            and str(node.children[0]) == "matches"
        ):
            args = _children(node.children[1] if len(node.children) > 1 else None)
            if len(args) == 2:
                self._visit_matches_func(args[0], args[1], negated=True)
                return
        raise UnsupportedDialectFeatureError(
            "this negation is not supported by this dialect",
            f"{type(self._dialect).__name__} pushes NOT down to the leaves of its "
            "operand and has no negated form of this one",
        )

    def _write_negated_in(self, lhs: Branch, rhs: Branch) -> None:
        """``NOT (x IN (a, b))`` as ``x != a AND x != b``: a list literal of
        numbers or strings only."""
        node = self._unwrap(rhs)
        elements = (
            _children(node.children[0])
            if isinstance(node, Tree) and node.data == "list_lit" and node.children
            else None
        )
        if not elements or not all(
            (tok := _get_literal_token(e)) is not None
            and not (_is_null_token(tok) or _is_bool_token(tok) or _is_bytes_token(tok))
            for e in elements
        ):
            raise UnsupportedDialectFeatureError(
                "this negated membership test is not supported by this dialect",
                "a negated membership test needs a non-empty list literal of numbers "
                "or strings",
            )
        column = self._is_null_column(lhs)
        for i, element in enumerate(elements):
            if i:
                self._w.write(" AND ")
            if column:
                # NOT x = a selects a missing x, as CEL's null != a is true
                # (SPEC.md, "NULL columns").
                self._dialect.write_null_safe_ne(
                    self._w,
                    partial(self._write_comparison_operand, lhs, element, bare_json=False),
                    partial(self._write_comparison_operand, element, lhs, bare_json=False),
                )
                continue
            self._write_comparison_operand(lhs, element, bare_json=False)
            self._w.write(" != ")
            self._write_comparison_operand(element, lhs, bare_json=False)

    def unary_neg(self, tree: TreeT) -> None:
        pass  # Handled by unary()

    # ---- Member access ----

    def member(self, tree: TreeT) -> None:
        if len(tree.children) == 1:
            self._visit_child(tree.children[0])
        else:
            raise UnsupportedExpressionError(
                "unsupported member expression",
                f"member has {len(tree.children)} children",
            )

    def member_dot(self, tree: TreeT) -> None:
        """Field access: a.b"""
        obj = tree.children[0]
        field_name = str(tree.children[1])

        # Check for JSON path
        table_name = self._get_root_ident(obj)

        # If the root identifier is declared as a flat JSONB variable, route to
        # JSON-path emission (skip schema validation — the caller declared it
        # JSONB explicitly).
        if self._is_json_variable_root(table_name):
            self._build_json_path(tree)
            return

        # Schema validation (before JSON check and SQL writing)
        if table_name and not self._is_comprehension_var(table_name):
            first_field = self._get_first_field(obj, field_name)
            self._validate_field_in_schema(table_name, first_field)

        if table_name and self._is_field_json(table_name, self._get_first_field(obj, field_name)):
            self._build_json_path(tree)
            return

        self._visit_child(obj)
        self._w.write(".")
        self._dialect.validate_column_name(field_name)
        self._w.write(field_name)

    def member_dot_arg(self, tree: TreeT) -> None:
        """Method call: a.method(args) or comprehension macro."""
        obj = tree.children[0]
        method_name = str(tree.children[1])
        args_node = tree.children[2] if len(tree.children) > 2 else None
        args = _children(args_node)

        # Comprehension macros
        if method_name in ("all", "exists", "exists_one", "map", "filter"):
            self._visit_comprehension(
                obj,
                method_name,
                args,
                top=id(tree) in self._top_nodes,
                under_not=id(tree) in self._not_operands,
                top_not_operand=id(tree) in self._top_not_operands,
                value=self._value_depth > 0,
                operand=id(tree) in self._relation_operands,
            )
            return

        # String methods
        if method_name == "contains":
            self._visit_contains(obj, args)
            return
        if method_name == "startsWith":
            self._visit_starts_with(obj, args, whole=id(tree) in self._whole_nodes)
            return
        if method_name == "endsWith":
            self._visit_ends_with(obj, args, whole=id(tree) in self._whole_nodes)
            return
        if method_name == "matches":
            self._visit_matches_method(obj, args)
            return
        if method_name == "size":
            self._visit_size_method(obj)
            return
        if method_name == "lowerAscii":
            self._w.write("LOWER(")
            self._visit_child(obj)
            self._w.write(")")
            return
        if method_name == "upperAscii":
            self._w.write("UPPER(")
            self._visit_child(obj)
            self._w.write(")")
            return
        if method_name == "trim":
            self._w.write("TRIM(")
            self._visit_child(obj)
            self._w.write(")")
            return
        if method_name == "charAt":
            self._visit_char_at(obj, args)
            return
        if method_name == "indexOf":
            self._visit_index_of(obj, args)
            return
        if method_name == "lastIndexOf":
            self._visit_last_index_of(obj, args)
            return
        if method_name == "substring":
            self._visit_substring(obj, args)
            return
        if method_name == "replace":
            self._visit_replace(obj, args)
            return
        if method_name == "reverse":
            self._dialect.write_reverse(self._w, lambda: self._visit_child(obj))
            return
        if method_name == "split":
            self._visit_split(obj, args)
            return
        if method_name == "join":
            self._visit_join(obj, args)
            return
        if method_name == "format":
            self._visit_format(obj, args)
            return

        # Timestamp methods
        if method_name in self._ACCESSOR_PARTS:
            self._visit_timestamp_extract(obj, method_name, args)
            return

        raise UnsupportedExpressionError(
            "unsupported method call",
            f"unknown method: {method_name}",
        )

    def member_index(self, tree: TreeT) -> None:
        """Index access: a[0] or a["key"]."""
        obj = tree.children[0]
        index_expr = tree.children[1]

        # Check if this is a map key access (string index)
        index_literal = _get_literal_token(index_expr)
        if index_literal and _is_string_token(index_literal):
            raw_key = _strip_quotes(str(index_literal))
            self._dialect.validate_json_key(raw_key)
            # If the indexed object's root is declared as a flat JSONB
            # variable, emit JSON-path extraction instead of plain dot access.
            root = self._get_root_ident(obj)
            if self._is_json_variable_root(root):
                self._build_json_path(tree)
                return
            self._dialect.validate_column_name(raw_key)
            self._visit_child(obj)
            self._w.write(f".{raw_key}")
            return

        if self._is_json_index_chain(tree) and (
            (index_literal is not None and _is_int_token(index_literal))
            or id(tree) in self._computed_list_steps
            or _numeric_index_literal(index_expr) is not None
        ):
            self._write_json_index_chain(tree)
            return

        # Array index access
        if index_literal and _is_int_token(index_literal):
            idx = _checked_list_index(index_literal)
            if self._json_list_column(obj) is not None:
                # A list that is the JSON column itself, a dyn variable or a
                # repeated JSON column: the index is the path, read as text
                # (conformance SPEC.md, "JSON lists", an element compared
                # with a value).
                column = obj
                self._dialect.write_json_list_index(
                    self._w, lambda: self._visit_child(column), [], idx
                )
                return
            if self._json_access_steps(obj) > 0:
                # An index into a list held in JSON is a step of the path,
                # read as text: doc->'labels'->>0 (SPEC.md, "JSON lists").
                write_base, keys, _ = self._json_value_path(obj)

                def write_element() -> None:
                    self._dialect.write_json_list_index(self._w, write_base, keys, idx)

                # An element of a list<int|uint|double> value of a JSON
                # variable is a number, as a value of a map<string,int> one is.
                element_type = self._json_list_element_type(tree)
                if element_type == "uint":
                    self._dialect.write_json_uint(self._w, write_element)
                elif element_type == "int" and self._json_int_cast:
                    self._dialect.write_json_int(self._w, write_element, element_type)
                elif element_type in ("int", "double"):
                    self._dialect.write_json_number(self._w, write_element)
                else:
                    write_element()
                return
            if self._has_string_elements(obj) or self._keeps_dyn_json_elements(obj):
                # An element of a list of strings is text (conformance
                # SPEC.md, "Indexes into lists of strings on MySQL").
                node = self._unwrap_precedence(obj)
                self._dialect.write_text_list_index_const(
                    self._w,
                    lambda: self._visit_subscript_operand(obj),
                    idx,
                    column=isinstance(node, Tree)
                    and node.data in ("ident", "member_dot")
                    and self._is_column_reference(obj),
                )
                return
            self._dialect.write_list_index_const(
                self._w,
                lambda: self._visit_subscript_operand(obj),
                idx,
            )
            return

        # Dynamic index
        write = (
            self._dialect.write_text_list_index
            if self._has_string_elements(obj) or self._keeps_dyn_json_elements(obj)
            else self._dialect.write_list_index
        )
        write(
            self._w,
            lambda: self._visit_subscript_operand(obj),
            lambda: self._visit_child(index_expr),
        )

    def _write_json_index_chain(self, tree: TreeT) -> None:
        """An index into a list held in JSON, a step of the path, the last
        one here, read as text (SPEC.md, "JSON lists"; "JSON key chains",
        "An index reads only a list"; "Computed list indexes")."""
        root_node, parts = self._collect_json_chain(tree)
        root_is_column = self._is_json_variable_root(self._get_root_ident(root_node))

        def write_chain_element() -> None:
            self._emit_json_path(root_node, parts, root_is_column=root_is_column)

        if json_path_reads_nothing(parts):
            write_chain_element()
            return
        element_type = self._json_list_element_type(tree)
        if element_type == "uint":
            self._dialect.write_json_uint(self._w, write_chain_element)
        elif element_type == "int" and self._json_int_cast:
            self._dialect.write_json_int(self._w, write_chain_element, element_type)
        elif element_type in ("int", "double"):
            self._dialect.write_json_number(self._w, write_chain_element)
        else:
            write_chain_element()

    def _visit_subscript_operand(self, obj: Branch) -> None:
        """Write the list being subscripted, parenthesized where the dialect
        subscripts only a column reference without parentheses (PostgreSQL),
        and where it is a split with a limit written as ``CASE ... END``."""
        node = self._unwrap_precedence(obj)
        if isinstance(node, Tree) and node.data == "member_index" and not self._is_json_list_index(node):
            # l[i][j]: the list l is parenthesized where it needs it, and the
            # two subscripts follow each other, (ARRAY[ARRAY['a']])[1][1] on
            # PostgreSQL, where ((...)[1])[1] is NULL for a 2-D array
            # (conformance SPEC.md, "Addition and concatenation").
            self._visit_child(obj)
            return
        if (
            self._dialect.subscript_needs_parentheses() and not self._is_column_reference(obj)
        ) or (self._split_with_case_limit(obj) and not self._dialect.subscript_is_call()):
            self._w.write("(")
            self._visit_child(obj)
            self._w.write(")")
        else:
            self._visit_child(obj)

    def _is_column_reference(self, tree: Branch) -> bool:
        """True for a plain ``name`` or ``table.field`` (as written, not JSON),
        an already parenthesized expression, or a subscript of one of those."""
        node = self._unwrap_precedence(tree)
        if not isinstance(node, Tree):
            return False
        if node.data in ("ident", "paren_expr"):
            return True
        if node.data == "member_index":
            return self._is_column_reference(node.children[0])
        if node.data == "member_dot":
            root = self._get_root_ident(node.children[0])
            if root is None or self._is_json_variable_root(root):
                return False
            if not self._is_comprehension_var(root) and self._is_field_json(
                root, self._get_first_field(node.children[0], str(node.children[1]))
            ):
                return False
            return self._is_column_reference(node.children[0])
        return False

    def member_object(self, tree: TreeT) -> None:
        raise UnsupportedExpressionError("object construction not supported in SQL conversion")

    # ---- Primary expressions ----

    def primary(self, tree: TreeT) -> None:
        if len(tree.children) == 1:
            self._visit_child(tree.children[0])
        else:
            raise UnsupportedExpressionError(
                "unsupported primary expression",
                f"primary has {len(tree.children)} children",
            )

    def ident(self, tree: TreeT) -> None:
        """Bare identifier."""
        name = str(tree.children[0])
        # Don't validate or alias comprehension iteration variables
        if self._is_comprehension_var(name):
            if name in self._json_element_vars and self._text_json_elements:
                # An element held as JSON, an operand of a comparison: its
                # text (checklist P). Anywhere else, a map() result among
                # them, it stays JSON.
                self._dialect.write_json_element_text(
                    self._w, name, self._json_element_vars[name]
                )
                return
            self._dialect.write_comprehension_element(self._w, name)
            return
        resolved = self._column_aliases.get(name, name)
        self._dialect.validate_column_name(resolved)
        self._w.write(resolved)

    def ident_arg(self, tree: TreeT) -> None:
        """Function call: func(args)."""
        func_name = str(tree.children[0])
        args_node = tree.children[1] if len(tree.children) > 1 else None
        args = _children(args_node)

        # has() function
        if func_name == "has":
            self._visit_has(
                args,
                top=self._is_top(tree),
                negated=id(self._unwrap_precedence(tree)) in self._not_operands,
            )
            return

        # size() function
        if func_name == "size":
            if len(args) == 1:
                self._visit_size_func(args[0])
            return

        # matches() function-style
        if func_name == "matches":
            if len(args) == 2:
                self._visit_matches_func(args[0], args[1])
                return

        # Type cast functions
        if func_name in ("bool", "bytes", "double", "int", "uint", "string"):
            self._visit_type_cast(func_name, args)
            return

        # timestamp() function
        if func_name == "timestamp":
            self._visit_timestamp_func(args)
            return

        # duration() function
        if func_name == "duration":
            self._visit_duration_func(args)
            return

        # interval() function
        if func_name == "interval":
            self._visit_interval_func(args)
            return

        # date/time/datetime functions
        if func_name in ("date", "time", "datetime"):
            self._visit_datetime_constructor(func_name, args)
            return

        # current_date, current_datetime
        if func_name in ("current_date", "current_datetime"):
            self._visit_current_datetime(func_name, args)
            return

        # Generic uppercase function
        self._w.write(func_name.upper())
        self._w.write("(")
        for i, arg in enumerate(args):
            if i > 0:
                self._w.write(", ")
            self._visit_child(arg)
        self._w.write(")")

    def dot_ident_arg(self, tree: TreeT) -> None:
        func_name = str(tree.children[0])
        self._w.write(f".{func_name}(")
        if len(tree.children) > 1:
            args_node = tree.children[1]
            for i, arg in enumerate(_children(args_node)):
                if i > 0:
                    self._w.write(", ")
                self._visit_child(arg)
        self._w.write(")")

    def dot_ident(self, tree: TreeT) -> None:
        name = str(tree.children[0])
        self._w.write(f".{name}")

    # Nodes of the expression whose SQL is one term wherever it stands, so
    # that parentheses around one in CEL add nothing.
    _ONE_TERM_NODES = frozenset(
        {"ident", "literal", "member_dot", "member_index", "member_dot_arg",
         "ident_arg", "list_lit", "map_lit"}
    )

    def paren_expr(self, tree: TreeT) -> None:
        """Parenthesized expression. Parentheses that group nothing are left
        out, as the expression without them is written (conformance SPEC.md,
        "Limits"): around an operand of a comparison that is one term
        (``((age)) > 0``) or a sum or product (``(age + 1) > 0``), and all
        but one pair of nested ones. Nested pairs are stepped through in a
        loop, not a visit each, so redundant parentheses take no recursion
        and no visit-depth budget (they are no node of CEL's syntax tree)."""
        while True:
            nested = self._unwrap_precedence(tree.children[0])
            if not (
                isinstance(nested, Tree)
                and nested.data == "paren_expr"
                and len(nested.children) == 1
            ):
                break
            # ((e)) is (e).
            if id(tree) in self._top_nodes:
                self._mark_top(nested)
            if id(tree) in self._relation_operands:
                self._relation_operands.add(id(nested))
            tree = nested
        inner = self._unwrap(tree)
        if (
            isinstance(inner, Tree)
            and id(tree) in self._relation_operands
            and (
                (inner.data in self._ONE_TERM_NODES and inner.data != "list_lit")
                or (
                    inner.data in ("addition", "multiplication")
                    and len(inner.children) == 2
                )
            )
        ):
            if id(tree) in self._top_nodes:
                self._mark_top(inner)
            self._visit_child(inner)
            return
        self._mark_whole(tree.children[0])
        if id(tree) in self._top_nodes:
            self._mark_top(tree.children[0])
        if id(tree) in self._not_operands and self._is_bare_call_membership(tree.children[0]):
            # NOT map_contains_key(...) on Spark: one call needs none.
            self._visit_child(tree.children[0])
            return
        self._w.write("(")
        self._visit_child(tree.children[0])
        self._w.write(")")

    # ---- Literals ----

    def literal(self, tree: TreeT) -> None:
        token = tree.children[0]
        if not isinstance(token, Token):
            raise UnsupportedExpressionError("unexpected literal structure")

        if _is_null_token(token):
            self._w.write("NULL")
        elif _is_bool_token(token):
            self._w.write("TRUE" if str(token).lower() == "true" else "FALSE")
        elif _is_int_token(token):
            val = int(str(token), 0)
            if self._parameterize:
                idx = self._add_param(val)
                self._dialect.write_param_placeholder(self._w, idx)
            else:
                self._w.write(str(val))
        elif _is_uint_token(token):
            raw = str(token).rstrip("uU")
            val = int(raw, 0)
            if self._parameterize:
                idx = self._add_param(val)
                self._dialect.write_param_placeholder(self._w, idx)
            else:
                self._dialect.write_uint_literal(self._w, val)
        elif _is_float_token(token):
            fval = float(str(token))
            if self._parameterize:
                idx = self._add_param(fval)
                self._dialect.write_param_placeholder(self._w, idx)
            elif math.isfinite(fval):
                # The shortest digits, positional or exponent form by
                # magnitude, however the source spells the number (SPEC.md,
                # "Double literals").
                self._w.write(format_double(fval))
            else:
                # A literal beyond the double range (1e400) reads as
                # infinity; it has no finite text, so it is copied as written,
                # as it always has been.
                self._w.write(str(token))
        elif _is_string_token(token):
            raw = _strip_quotes(str(token))
            # Process escape sequences for non-raw strings
            if not str(token).startswith(("r'", 'r"', "R'", 'R"')):
                raw = self._process_escapes(raw)
            validate_no_null_bytes(raw)
            if self._parameterize:
                idx = self._add_param(raw)
                self._dialect.write_param_placeholder(self._w, idx)
            else:
                self._dialect.write_string_literal(self._w, raw)
        elif _is_bytes_token(token):
            self._write_bytes_literal(token, typed=True)
        else:
            raise UnsupportedExpressionError(
                "unsupported literal type",
                f"unknown token type: {token.type}",
            )

    def _write_bytes_literal(self, token: Token, *, typed: bool) -> None:
        """Write a CEL bytes literal as the bytes it denotes.

        ``typed``: nothing else gives the literal a type, so it is written in a
        form that is binary on its own (``'\\x..'::bytea`` on PostgreSQL,
        ``'\\x..'::BLOB`` on DuckDB). A comparison operand is written untyped:
        the other operand gives it its type.
        """
        byte_val = decode_bytes_literal(str(token))
        if not self._parameterize and len(byte_val) > MAX_BYTE_ARRAY_LENGTH:
            raise InvalidByteArrayLengthError(
                "byte array too long",
                f"byte array length {len(byte_val)} exceeds limit {MAX_BYTE_ARRAY_LENGTH}",
            )
        if self._parameterize:
            idx = self._add_param(byte_val)
            self._dialect.write_param_placeholder(self._w, idx)
        elif typed:
            self._dialect.write_typed_bytes_literal(self._w, byte_val)
        else:
            self._dialect.write_bytes_literal(self._w, byte_val)

    def _visit_comparison_operand(self, tree: Branch, other: Branch) -> None:
        """Visit an operand of a comparison whose other operand is ``other``.

        A bytes literal compared with anything but another bytes literal is
        written untyped (``data = '\\x74657374'`` on PostgreSQL): the other
        operand gives it its type. Two bytes literals compared with each other
        are both written typed, as nothing else types them.
        """
        node = self._unwrap_precedence(tree)
        token = _get_literal_token(node) if isinstance(node, Tree) else None
        if (
            isinstance(node, Tree)
            and node.data == "literal"
            and token is not None
            and _is_bytes_token(token)
            and not self._is_bytes_literal(other)
        ):
            self._depth += 1
            try:
                self._check_limits()
                self._write_bytes_literal(token, typed=False)
            finally:
                self._depth -= 1
            return
        if self._is_negation(node):
            # NOT binds less tightly than a comparison: active = (NOT adult);
            # active = NOT adult does not parse on MySQL or Spark (SPEC.md,
            # "Negation as an operand").
            self._w.write("(")
            self._visit_child(tree)
            self._w.write(")")
            return
        self._visit_as_text(tree)

    @staticmethod
    def _is_negation(node: Branch) -> bool:
        """Whether ``node`` (unwrapped of precedence wrappers) is ``!x``."""
        return (
            isinstance(node, Tree)
            and node.data == "unary"
            and len(node.children) == 2
            and isinstance(node.children[0], Tree)
            and node.children[0].data == "unary_not"
        )

    def _is_bytes_literal(self, tree: Branch) -> bool:
        node = self._unwrap(tree)
        if not (isinstance(node, Tree) and node.data == "literal" and node.children):
            return False
        token = node.children[0]
        return isinstance(token, Token) and _is_bytes_token(token)

    def list_lit(self, tree: TreeT) -> None:
        """List literal: [1, 2, 3] -> ARRAY[1, 2, 3]."""
        if not self._dialect.supports_lists_of_lists() and self._is_list_of_lists(tree):
            raise _no_lists_of_lists(self._dialect)
        self._dialect.write_array_literal_open(self._w)
        if tree.children:
            exprlist = tree.children[0]
            if isinstance(exprlist, Tree) and exprlist.data == "exprlist":
                for i, child in enumerate(exprlist.children):
                    if i > 0:
                        self._w.write(", ")
                    self._visit_child(child)
        self._dialect.write_array_literal_close(self._w)

    def map_lit(self, tree: TreeT) -> None:
        """Map literal: {"k": v} -> ROW(v) with .k access."""
        self._dialect.write_struct_open(self._w)
        if tree.children:
            mapinits = tree.children[0]
            if isinstance(mapinits, Tree) and mapinits.data == "mapinits":
                # mapinits children alternate: key, value, key, value...
                children = mapinits.children
                first = True
                for i in range(0, len(children), 2):
                    if not first:
                        self._w.write(", ")
                    first = False
                    # Only write the value, key is used for field access
                    self._visit_child(children[i + 1])
        self._dialect.write_struct_close(self._w)

    def exprlist(self, tree: TreeT) -> None:
        for i, child in enumerate(tree.children):
            if i > 0:
                self._w.write(", ")
            self._visit_child(child)

    def mapinits(self, tree: TreeT) -> None:
        children = tree.children
        first = True
        for i in range(0, len(children), 2):
            if not first:
                self._w.write(", ")
            first = False
            self._visit_child(children[i + 1])

    def fieldinits(self, tree: TreeT) -> None:
        children = tree.children
        first = True
        for i in range(0, len(children), 2):
            if not first:
                self._w.write(", ")
            first = False
            self._visit_child(children[i + 1])

    # ---- String functions ----

    def _visit_contains(self, obj: Branch, args: list[Branch], *, negated: bool = False) -> None:
        if len(args) != 1:
            raise InvalidArgumentsError("contains() requires exactly 1 argument")
        needle_token = _get_literal_token(args[0])
        if needle_token and _is_string_token(needle_token):
            raw = _strip_quotes(str(needle_token))
            if not str(needle_token).startswith(("r'", 'r"', "R'", 'R"')):
                raw = self._process_escapes(raw)
            validate_no_null_bytes(raw, "string literals")
        write = self._dialect.write_negated_contains if negated else self._dialect.write_contains
        write(
            self._w,
            lambda: self._visit_child(obj),
            lambda: self._visit_child(args[0]),
        )

    def _visit_starts_with(
        self, obj: Branch, args: list[Branch], *, whole: bool = False, negated: bool = False
    ) -> None:
        self._visit_like_affix(obj, args, "startsWith", prefix=True, whole=whole, negated=negated)

    def _visit_ends_with(
        self, obj: Branch, args: list[Branch], *, whole: bool = False, negated: bool = False
    ) -> None:
        self._visit_like_affix(obj, args, "endsWith", prefix=False, whole=whole, negated=negated)

    def _visit_like_affix(
        self,
        obj: Branch,
        args: list[Branch],
        name: str,
        *,
        prefix: bool,
        whole: bool,
        negated: bool = False,
    ) -> None:
        """``startsWith`` (``prefix``) or ``endsWith`` as ``LIKE``.

        A string literal argument is escaped here and written as one pattern
        literal. Any other argument, such as a comprehension variable, is
        escaped in SQL: its ``\\``, ``%`` and ``_`` are prefixed with the
        escape character by nested ``REPLACE`` calls, so a value such as
        ``5_`` matches only itself.
        """
        if len(args) != 1:
            raise InvalidArgumentsError(f"{name}() requires exactly 1 argument")
        token = _get_literal_token(args[0])
        if token is not None and not _is_string_token(token):
            raise InvalidArgumentsError(f"{name}() requires a string argument")
        raw: str | None = None
        if token is not None:
            raw = _strip_quotes(str(token))
            if not str(token).startswith(("r'", 'r"', "R'", 'R"')):
                raw = self._process_escapes(raw)
            validate_no_null_bytes(raw, "LIKE patterns")
        if not self._dialect.affix_match_uses_like():
            # The dialect's own form, which takes the argument as it is: a
            # literal needs only the escaping of a string literal, and is
            # inlined, as a LIKE pattern is.
            def write_affix() -> None:
                if raw is not None:
                    self._dialect.write_string_literal(self._w, raw)
                else:
                    self._visit_child(args[0])

            write = self._dialect.write_starts_with if prefix else self._dialect.write_ends_with
            write(self._w, lambda: self._visit_child(obj), write_affix, negated=negated)
            return
        if negated:
            # Only reached where the dialect pushes negation down, and every
            # such dialect so far has its own form.
            raise UnsupportedDialectFeatureError(
                f"a negated {name}() is not supported by this dialect",
                f"{type(self._dialect).__name__} pushes NOT down but writes {name}() "
                "with LIKE",
            )
        # The string is the left operand of LIKE, as of a comparison.
        self._write_json_safe_operand(obj, lambda: self._visit_child(obj), bare_json=whole)
        self._w.write(" LIKE ")
        if raw is not None:
            pattern = escape_like_pattern(raw)
            self._dialect.write_string_literal(
                self._w, pattern + "%" if prefix else "%" + pattern
            )
        else:
            def write_escaped() -> None:
                lit = self._dialect.write_string_literal
                self._w.write("REPLACE(REPLACE(REPLACE(")
                self._visit_child(args[0])
                for old, new in (("\\", "\\\\"), ("%", "\\%"), ("_", "\\_")):
                    self._w.write(", ")
                    lit(self._w, old)
                    self._w.write(", ")
                    lit(self._w, new)
                    self._w.write(")")

            def write_wildcard() -> None:
                self._dialect.write_string_literal(self._w, "%")

            if prefix:
                self._dialect.write_like_pattern_concat(self._w, write_escaped, write_wildcard)
            else:
                self._dialect.write_like_pattern_concat(self._w, write_wildcard, write_escaped)
        self._dialect.write_like_escape(self._w)

    def _visit_matches_method(self, obj: Branch, args: list[Branch]) -> None:
        if len(args) != 1:
            raise InvalidArgumentsError("matches() requires exactly 1 argument")
        self._visit_matches_func(obj, args[0])

    def _visit_matches_func(
        self, target: Branch, pattern_expr: Branch, *, negated: bool = False
    ) -> None:
        """``target.matches(pattern)`` and ``matches(target, pattern)``.

        A string literal pattern is translated from RE2 for the dialect and
        checked (length, nesting, lookaround, nested quantifiers) by
        ``Dialect.convert_regex``; a leading ``(?i)`` becomes the dialect's
        case-insensitive form. Any other pattern, such as a column, is known
        only when the query runs: it is passed to the engine unchanged through
        ``Dialect.write_regex_match_expr``, and none of those checks apply.
        """
        token = _get_literal_token(pattern_expr)
        if token is None:
            def write_pattern() -> None:
                # Anything but a column reference is parenthesized: as the
                # right operand of an infix operator (~, REGEXP, RLIKE),
                # name ~ '^' || prefix would read as (name ~ '^') || prefix.
                if self._is_column_reference(pattern_expr):
                    self._visit_child(pattern_expr)
                    return
                self._w.write("(")
                self._visit_child(pattern_expr)
                self._w.write(")")

            write_expr = (
                self._dialect.write_negated_regex_match_expr
                if negated
                else self._dialect.write_regex_match_expr
            )
            write_expr(self._w, lambda: self._visit_child(target), write_pattern)
            return
        if not _is_string_token(token):
            raise InvalidArgumentsError("matches() requires a string pattern")
        raw = _strip_quotes(str(token))
        if not str(token).startswith(("r'", 'r"', "R'", 'R"')):
            raw = self._process_escapes(raw)
        converted_pattern, case_insensitive = self._dialect.convert_regex(raw)
        write_match = (
            self._dialect.write_negated_regex_match
            if negated
            else self._dialect.write_regex_match
        )
        write_match(
            self._w,
            lambda: self._visit_child(target),
            converted_pattern,
            case_insensitive,
        )

    def _visit_size_method(self, obj: Branch) -> None:
        """``x.size()``: the same as ``size(x)`` (``_visit_size_func``)."""
        self._visit_size_func(obj)

    def _is_list_concatenation(self, tree: Branch) -> bool:
        """``a + b`` of lists. Its length takes no ``COALESCE(..., 0)``: two
        NULL lists concatenate to NULL, where CEL fails (conformance SPEC.md,
        "NULL list columns")."""
        node = self._unwrap(tree)
        if not (isinstance(node, Tree) and node.data == "addition" and len(node.children) == 2):
            return False
        op_node, rhs = node.children
        return (
            isinstance(op_node, Tree)
            and op_node.data == "addition_add"
            and bool(op_node.children)
            and (self._is_array_expression(op_node.children[0]) or self._is_array_expression(rhs))
        )

    def _is_list_of_lists(self, tree: Branch) -> bool:
        """Whether ``tree`` is known to be a list whose elements are lists: a
        list literal with a list element, a native list column declared with
        more than one dimension, or a concatenation or conditional with an
        operand or branch that is one. Parentheses are seen through."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree):
            return False
        literal = _unwrap_to_data(node, "list_lit")
        if literal is not None and _tree_is_list_literal(node):
            exprlist = literal.children[0] if literal.children else None
            items = exprlist.children if isinstance(exprlist, Tree) else []
            return any(
                isinstance(item, Tree) and self._is_array_expression(item) for item in items
            )
        if node.data == "addition" and len(node.children) == 2:
            op_node, rhs = node.children
            return (
                isinstance(op_node, Tree)
                and op_node.data == "addition_add"
                and bool(op_node.children)
                and (self._is_list_of_lists(op_node.children[0]) or self._is_list_of_lists(rhs))
            )
        if node.data == "expr" and len(node.children) == 3:
            # c ? a : b: a list of lists if a branch is one.
            return self._is_list_of_lists(node.children[1]) or self._is_list_of_lists(
                node.children[2]
            )
        if node.data in ("ident", "member_dot") and self._is_native_list_column(node):
            found = self._native_list_field(node)
            return found is not None and (
                found.dimensions > 1
                or found.element_type.strip().lower().startswith("list<")
            )
        return False

    def _native_list_field(self, node: TreeT) -> FieldSchema | None:
        """The schema field of the native list column ``node``
        (``_is_native_list_column``)."""
        if node.data == "ident":
            name = str(node.children[0])
            for schema in self._schemas.values():
                found = schema.find_field(name)
                if found is not None:
                    return found
            return None
        return self._object_path_field(node)

    def _is_conditional_list(self, tree: Branch) -> bool:
        """``c ? a : b`` where a branch is a list. Its length is the list
        length that is NULL for a NULL list, with no ``COALESCE(..., 0)``: the
        branch taken may be a list column that is NULL, where CEL fails
        (SPEC.md, "NULL list columns"). Parentheses and nested conditionals
        are seen through (``_is_array_expression``)."""
        node = self._unwrap(tree)
        return (
            isinstance(node, Tree)
            and node.data == "expr"
            and len(node.children) == 3
            and self._is_array_expression(node)
        )

    def _fold_empty_list(self, tree: Branch) -> bool:
        """Whether ``tree`` is the empty list (``_empty_list_chain``), whose
        size is written as 0 without a visit. The levels the visit would
        have counted are checked first: its nodes against ``max_depth`` and
        its ``map()``/``filter()`` macros against the comprehension nesting
        limit, so folding raises the errors the visit raises."""
        chain = _empty_list_chain(tree)
        if chain is None:
            return False
        nodes, macros = chain
        self._depth += nodes
        try:
            self._check_limits()
        finally:
            self._depth -= nodes
        deepest = self._comprehension_depth + macros
        if macros and deepest > MAX_COMPREHENSION_DEPTH:
            raise MaxComprehensionDepthExceededError(
                "comprehension nesting depth exceeded",
                f"depth {deepest - 1} exceeds limit {MAX_COMPREHENSION_DEPTH}",
            )
        return True

    def _write_conditional_list_size(self, tree: Branch) -> None:
        """``size(c ? a : b)`` of lists is ``CASE c WHEN TRUE THEN size(a)
        WHEN FALSE THEN size(b) END``: each branch takes the length its own
        form needs. One length of the whole CASE does not serve: PostgreSQL's
        CARDINALITY counts every scalar of a list of lists, and on MySQL an
        empty map() or filter() is NULL through JSON_ARRAYAGG, where its size
        is 0. NULL where ``c`` is, as the conditional is (conformance SPEC.md,
        "Conditionals"); a branch that is a NULL list column is NULL by
        ``size()``'s own rule ("NULL list columns")."""
        node = self._unwrap(tree)
        assert isinstance(node, Tree)
        cond, when_true, when_false = node.children
        self._value_depth += 1
        try:
            self._case_conditions.add(id(self._unwrap(cond)))
            self._w.write("CASE ")
            self._visit_predicate(cond)
            self._w.write(" WHEN TRUE THEN ")
            self._visit_size_along(when_true)
            self._w.write(" WHEN FALSE THEN ")
            self._visit_size_along(when_false)
            self._w.write(" END")
        finally:
            self._value_depth -= 1

    def _visit_size_along(self, branch: Branch) -> None:
        """``size()`` of a branch of a conditional list. A branch that is a
        conditional list itself is written without a visit, so it is counted
        in the depth as visiting it would count it: one level for each node from
        the branch down through its precedence wrappers and parentheses to
        the node ``size()`` reads, each checked against ``max_depth``. So a
        nested conditional costs the depth it costs elsewhere. Any other
        branch is visited, which counts its own levels."""
        if not self._is_conditional_list(branch):
            self._visit_size_func(branch)
            return
        steps = 0
        node: Branch = branch
        try:
            while True:
                self._depth += 1
                steps += 1
                self._check_limits()
                if not (
                    isinstance(node, Tree)
                    and len(node.children) == 1
                    and (node.data in self._PRECEDENCE_WRAPPERS or node.data == "paren_expr")
                ):
                    break
                node = node.children[0]
            self._visit_size_func(branch)
        finally:
            self._depth -= steps

    def _write_array_length_guarded(self, tree: Branch) -> None:
        """The length of a list. Of ``map()`` or ``filter()`` (written as a
        subquery) over a list that may be NULL it is guarded ``CASE WHEN L IS
        NOT NULL THEN <length> END``: the subquery over a NULL list is an
        empty list, where CEL fails (conformance SPEC.md, "NULL list
        columns"). A chain of them, ``L.filter(...).map(...)``, is guarded on
        the list it starts from, parentheses ignored:
        ``(L.filter(...)).map(...)`` too. The guard is only ever a column or
        a JSON key list, which need no parentheses of their own."""
        guard = None
        node = self._unwrap(tree)
        source: Branch | None = None
        while (
            isinstance(node, Tree)
            and node.data == "member_dot_arg"
            and len(node.children) > 1
            and str(node.children[1]) in ("map", "filter")
        ):
            source = node = self._unwrap(node.children[0])
        if source is not None:
            guard = self._list_null_test(source)
        if guard is not None:
            self._w.write("CASE WHEN ")
            guard()
            self._w.write(" THEN ")
        self._dialect.write_array_length(self._w, 1, lambda: self._visit_child(tree))
        if guard is not None:
            self._w.write(" END")

    def _write_length(self, tree: Branch) -> None:
        """Length of a string in characters, or of a bytes value in bytes."""
        if self._is_bytes_expression(tree):
            self._dialect.write_bytes_length(self._w, lambda: self._visit_child(tree))
            return
        self._dialect.write_string_length(self._w, lambda: self._visit_child(tree))

    def _write_json_list_size(self, tree: Branch) -> bool:
        """size() of a list held in JSON counts its elements, not the
        characters of its text. Returns False if ``tree`` is not one."""
        source = self._json_array_source(tree, require_list=True)
        if source is None:
            return False
        write_array, is_jsonb = source
        self._dialect.write_json_array_length(
            self._w, lambda: write_array(True), is_jsonb=is_jsonb
        )
        return True

    def _visit_size_func(self, arg: Branch) -> None:
        """size(x) function call."""
        if self._fold_empty_list(arg):
            # The size of [] is 0 on every dialect. PostgreSQL cannot type
            # ARRAY[] ("cannot determine type of empty array"), even in a
            # branch that is not taken.
            self._w.write("0")
            return
        if self._write_json_list_size(arg):
            return
        if self._is_split_call(arg):
            self._dialect.write_split_length(
                self._w, lambda: self._visit_child(arg)
            )
            return
        if self._is_conditional_list(arg):
            self._write_conditional_list_size(arg)
            return
        if (
            self._is_native_list_column(arg)
            or self._is_lambda_comprehension_result(arg)
            or self._is_list_concatenation(arg)
        ):
            # NULL for a NULL list, as CEL fails on size(null) (SPEC.md, "NULL
            # list columns"); so is transform() or filter() of one. A list of
            # lists is counted along its first dimension only.
            if self._is_list_of_lists(arg):
                if not self._dialect.supports_lists_of_lists():
                    raise _no_lists_of_lists(self._dialect)
                self._dialect.write_nested_list_length(
                    self._w, lambda: self._visit_child(arg)
                )
            else:
                self._dialect.write_list_column_length(
                    self._w, lambda: self._visit_child(arg)
                )
            return
        if self._is_array_expression(arg):
            self._write_array_length_guarded(arg)
            return
        self._write_length(arg)

    def _write_substring_int(self, tree: Branch, *, grouped: bool = False) -> None:
        """A non-literal int argument of SUBSTRING (see
        ``Dialect.write_substring_int``)."""
        self._dialect.write_substring_int(
            self._w, lambda: self._visit_child(tree), grouped=grouped
        )

    def _visit_char_at(self, obj: Branch, args: list[Branch]) -> None:
        if len(args) != 1:
            raise InvalidArgumentsError("charAt() requires exactly 1 argument")
        idx = _int_literal(args[0])
        self._w.write("SUBSTRING(")
        self._visit_child(obj)
        self._w.write(", ")
        if idx is not None:
            self._w.write(str(idx + 1))
        else:
            self._write_substring_int(args[0])
            self._w.write(" + 1")
        self._w.write(", 1)")

    def _write_position(self, write_needle: WriteFunc, write_haystack: WriteFunc) -> None:
        self._dialect.write_string_position(self._w, write_needle, write_haystack)

    def _visit_index_of(self, obj: Branch, args: list[Branch]) -> None:
        if len(args) < 1 or len(args) > 2:
            raise InvalidArgumentsError("indexOf() requires 1 or 2 arguments")

        def write_needle() -> None:
            self._visit_child(args[0])

        if len(args) == 1:
            # indexOf(needle) -> CASE WHEN POSITION(needle IN str) > 0
            #   THEN POSITION(needle IN str) - 1 ELSE -1 END
            def write_str() -> None:
                self._visit_child(obj)

            self._w.write("CASE WHEN ")
            self._write_position(write_needle, write_str)
            self._w.write(" > 0 THEN ")
            self._write_position(write_needle, write_str)
            self._w.write(" - 1 ELSE -1 END")
            return

        # indexOf(needle, offset): the position in SUBSTRING(str, offset + 1).
        # A literal offset is folded into the position; a negative one is an
        # error (SPEC.md of the conformance suite, "indexOf with an offset").
        offset = _int_literal(args[1])
        if offset is not None and offset < 0:
            raise InvalidArgumentsError(
                "indexOf() offset must not be negative",
                f"indexOf() offset {offset} is negative",
            )

        def write_tail() -> None:
            self._w.write("SUBSTRING(")
            self._visit_child(obj)
            self._w.write(", ")
            if offset is not None:
                self._w.write(f"{offset + 1})")
            else:
                self._write_substring_int(args[1])
                self._w.write(" + 1)")

        self._w.write("CASE WHEN ")
        self._write_position(write_needle, write_tail)
        self._w.write(" > 0 THEN ")
        self._write_position(write_needle, write_tail)
        if offset is not None:
            self._w.write(f" + {offset} - 1 ELSE -1 END")
        else:
            self._w.write(" + ")
            if self._dialect.casts_index_of_offset_sum():
                self._write_substring_int(args[1])
            else:
                self._visit_child(args[1])
            self._w.write(" - 1 ELSE -1 END")

    def _visit_last_index_of(self, obj: Branch, args: list[Branch]) -> None:
        """lastIndexOf(sub) and lastIndexOf(sub, offset).

        The last match is found by reversing the string and the substring.
        With an offset, the last match that starts at or before the offset is
        the last match in the prefix that ends where a match starting at the
        offset would end, SUBSTRING(s, 1, offset + LENGTH(sub)); an offset at
        or past the end gives -1, and a negative one is an error (SPEC.md of
        the conformance suite, "lastIndexOf with an offset").
        """
        if len(args) < 1 or len(args) > 2:
            raise InvalidArgumentsError("lastIndexOf() requires 1 or 2 arguments")

        offset: int | None = None
        if len(args) == 2:
            offset = _int_literal(args[1])
            if offset is not None and offset < 0:
                raise InvalidArgumentsError(
                    "lastIndexOf() offset must not be negative",
                    f"lastIndexOf() offset {offset} is negative",
                )

        def write_sub() -> None:
            self._visit_child(args[0])

        def write_offset() -> None:
            if offset is not None:
                self._w.write(str(offset))
            else:
                self._visit_child(args[1])

        def write_str() -> None:
            if len(args) == 1:
                self._visit_child(obj)
                return
            # The prefix that ends where a match starting at the offset would.
            self._w.write("SUBSTRING(")
            self._visit_child(obj)
            self._w.write(", 1, ")
            if offset is not None:
                self._w.write(str(offset))
            else:
                self._write_substring_int(args[1])
            self._w.write(" + ")
            self._dialect.write_string_length(self._w, write_sub)
            self._w.write(")")

        def write_rev_needle() -> None:
            self._dialect.write_reverse(self._w, write_sub)

        def write_rev_str() -> None:
            self._dialect.write_reverse(self._w, write_str)

        self._w.write("CASE WHEN ")
        if len(args) == 2:
            self._write_length(obj)
            self._w.write(" > ")
            write_offset()
            self._w.write(" AND ")
        self._write_position(write_rev_needle, write_rev_str)
        self._w.write(" > 0 THEN ")
        if len(args) == 1:
            self._write_length(obj)
        else:
            self._dialect.write_string_length(self._w, write_str)
        self._w.write(" - ")
        self._write_position(write_rev_needle, write_rev_str)
        self._w.write(" - ")
        self._write_length(args[0])
        self._w.write(" + 1 ELSE -1 END")

    def _visit_substring(self, obj: Branch, args: list[Branch]) -> None:
        """substring(start[, end]) is SUBSTRING(s, start + 1[, end - start]).

        Integer literals are folded. A start that is not one is subtracted in
        one piece; on PostgreSQL every bound that is not a literal is cast to
        integer (``Dialect.write_substring_int``).
        """
        if len(args) < 1 or len(args) > 2:
            raise InvalidArgumentsError("substring() requires 1 or 2 arguments")

        start = _int_literal(args[0])
        end = _int_literal(args[1]) if len(args) == 2 else None

        self._w.write("SUBSTRING(")
        self._visit_child(obj)
        self._w.write(", ")
        if start is not None:
            self._w.write(str(start + 1))
        else:
            self._write_substring_int(args[0])
            self._w.write(" + 1")
        if len(args) == 2:
            self._w.write(", ")
            if start is not None and end is not None:
                self._w.write(str(end - start))
            else:
                if end is not None:
                    self._w.write(str(end))
                else:
                    self._write_substring_int(args[1])
                self._w.write(" - ")
                if start is not None:
                    self._w.write(str(start))
                else:
                    self._write_substring_int(args[0], grouped=True)
        self._w.write(")")

    def _visit_replace(self, obj: Branch, args: list[Branch]) -> None:
        if len(args) < 2 or len(args) > 3:
            raise InvalidArgumentsError("replace() requires 2 or 3 arguments")

        if len(args) == 3:
            # Check limit
            limit_token = _get_literal_token(args[2])
            if limit_token and _is_int_token(limit_token):
                limit = int(str(limit_token))
                if limit != -1:
                    raise UnsupportedOperationError(
                        "replace() with limit != -1 is not supported",
                        f"replace() limit={limit} not supported in SQL",
                    )

        self._w.write("REPLACE(")
        self._visit_child(obj)
        self._w.write(", ")
        self._visit_child(args[0])
        self._w.write(", ")
        self._visit_child(args[1])
        self._w.write(")")

    def _visit_split(self, obj: Branch, args: list[Branch]) -> None:
        if len(args) < 1 or len(args) > 2:
            raise InvalidArgumentsError("split() requires 1 or 2 arguments")

        write_delim = self._split_delimiter_writer(args[0])
        if len(args) == 1:
            # split(delimiter)
            self._dialect.write_split(
                self._w, lambda: self._visit_child(obj), write_delim
            )
            return

        # split(delimiter, limit). The limit decides the form, so it must be an
        # integer literal, and it is written as a number, never bound (the
        # conformance suite's SPEC.md, "Splitting a string").
        limit = self._split_limit(args[1])
        if limit < 0:
            # A negative limit is no limit.
            self._dialect.write_split(
                self._w, lambda: self._visit_child(obj), write_delim
            )
        elif limit < 2:
            # The empty list (0) or the string itself (1), NULL for a NULL
            # string; the delimiter is not written.
            self._dialect.write_split_short(
                self._w, lambda: self._visit_child(obj), limit
            )
        else:
            self._dialect.write_split_with_limit(
                self._w,
                lambda: self._visit_child(obj),
                write_delim,
                limit,
            )

    def _split_delimiter_writer(self, delim: Branch) -> Callable[[], None]:
        """The writer of a split() delimiter.

        A dialect whose split takes a regular expression (Spark) gets a
        literal delimiter with each of ``\\^$.|?*+()[]{}`` escaped, as CEL's
        delimiter is plain text, bound escaped in the parameterized
        conversion; a delimiter that is not a literal cannot be escaped there,
        and fails with ``UnsupportedDialectFeatureError`` where it is written
        (the conformance suite's SPEC.md, "Splitting a string")."""
        if not self._dialect.split_delimiter_is_regex():
            return lambda: self._visit_child(delim)

        def write() -> None:
            token = _get_literal_token(delim)
            if token is None or not _is_string_token(token):
                raise UnsupportedDialectFeatureError(
                    "split() delimiter must be a string literal on this dialect",
                    "the dialect's split takes a regular expression, and a "
                    "delimiter that is not a literal cannot be escaped",
                )
            raw = _strip_quotes(str(token))
            if not str(token).startswith(("r'", 'r"', "R'", 'R"')):
                raw = self._process_escapes(raw)
            validate_no_null_bytes(raw)
            self._write_string_value(quote_java_regex(raw))

        return write

    def _write_string_value(self, value: str) -> None:
        """A string as a literal, or bound as a parameter."""
        if self._parameterize:
            idx = self._add_param(value)
            self._dialect.write_param_placeholder(self._w, idx)
        else:
            self._dialect.write_string_literal(self._w, value)

    @staticmethod
    def _split_limit(arg: Branch) -> int:
        """The limit of ``split(d, n)``, which must be an integer literal.

        A limit that is not a literal decides at run time which form is right,
        and is refused with ``UnsupportedOperationError``."""
        token = _get_literal_token(arg)
        if token is None:
            raise UnsupportedOperationError(
                "split() limit must be an integer literal",
                "split() with a limit that is not a literal is not supported",
            )
        if not _is_int_token(token):
            raise InvalidArgumentsError("split() limit must be an integer literal")
        return int(str(token))

    def _split_with_case_limit(self, tree: Branch) -> bool:
        """Whether ``tree`` is ``s.split(d, n)`` whose SQL on this dialect is a
        ``CASE`` expression, which needs parentheses to be subscripted."""
        if not self._is_split_call(tree):
            return False
        node = tree
        while not (isinstance(node, Tree) and node.data == "member_dot_arg"):
            node = node.children[0]  # type: ignore[union-attr]
        args = _children(node.children[2] if len(node.children) > 2 else None)
        if len(args) != 2:
            return False
        try:
            limit = self._split_limit(args[1])
        except ConversionError:
            return False
        return self._dialect.split_with_limit_is_case(limit)

    def _visit_join(self, obj: Branch, args: list[Branch]) -> None:
        if len(args) > 1:
            raise InvalidArgumentsError("join() requires 0 or 1 arguments")
        if len(args) == 0:
            self._dialect.write_join(
                self._w,
                lambda: self._visit_child(obj),
                lambda: self._dialect.write_string_literal(self._w, ""),
            )
        else:
            self._dialect.write_join(
                self._w,
                lambda: self._visit_child(obj),
                lambda: self._visit_child(args[0]),
            )

    def _visit_format(self, obj: Branch, args: list[Branch]) -> None:
        if len(args) != 1:
            raise InvalidArgumentsError("format() requires exactly 1 argument (the arg list)")

        # Get the format string
        fmt_token = _get_literal_token(obj)
        if not fmt_token or not _is_string_token(fmt_token):
            raise InvalidArgumentsError("format() requires a string literal format")

        raw_fmt = _strip_quotes(str(fmt_token))
        if not str(fmt_token).startswith(("r'", 'r"', "R'", 'R"')):
            raw_fmt = self._process_escapes(raw_fmt)

        # Supported format specifiers that map to SQL %s
        _SUPPORTED_SPECIFIERS = {"s", "d", "f", "o", "e", "E", "g", "G"}

        # Check for unsupported format specifiers
        for m in re.finditer(r"%([a-zA-Z])", raw_fmt):
            spec = m.group(1)
            if spec not in _SUPPORTED_SPECIFIERS:
                raise UnsupportedOperationError(
                    f"unsupported format specifier %{spec}",
                    f"format specifier %{spec} cannot be converted to SQL",
                )

        # Normalize supported numeric specifiers (%d, %f, etc.) to %s before
        # dispatching to Dialect.write_format(). %s is universally accepted by
        # FORMAT()/printf()/format_string(), avoiding type-coercion mismatches
        # when CEL arguments don't match the original specifier exactly.
        sql_fmt = re.sub(r"%([dfoFeEgG])", "%s", raw_fmt)

        # Get the argument list
        arg_list = args[0]
        list_node = _unwrap_to_data(arg_list, "list_lit")

        write_args: list[Any] = []
        if list_node is not None and list_node.children:
            exprlist = list_node.children[0]
            if isinstance(exprlist, Tree) and exprlist.data == "exprlist":
                for child in exprlist.children:
                    write_args.append(
                        (lambda c=child: self._visit_child(c))  # noqa: B023
                    )

        self._dialect.write_format(self._w, sql_fmt, write_args)

    # ---- has() function ----

    def _write_has_guarded(
        self,
        write_form: Callable[[], None],
        write_base: Callable[[], None],
        keys: list[str],
        is_jsonb: bool,
        *,
        top: bool,
        negated: bool = False,
        element_test: str | None = None,
    ) -> None:
        """``has()`` of the JSON path ``keys`` inside ``write_base``, whose
        form ``write_form`` writes. At the top FALSE and NULL select the same
        rows, and the form is FALSE or NULL wherever CEL fails. Elsewhere it
        must be NULL there, and is guarded: ``CASE WHEN <parent is an object>
        THEN <form> END`` (``Dialect.write_json_has_guarded``; conformance
        SPEC.md, "JSON key chains", "``has()`` where CEL fails"). The operand
        of ``NOT`` that is a ``CASE`` is in parentheses (``negated``).

        ``element_test`` (``Dialect.element_object_test``) is the test that
        the loop element at the root is an object, made first, at the top
        too; for one key it is the guard, for a path the test of the parent
        joins it (SPEC.md, "``has()`` on a loop element")."""
        guard = not top and self._dialect.json_has_needs_object_guard()
        if element_test is not None:
            if negated:
                self._w.write("(")
            self._w.write(f"CASE WHEN {element_test}")
            if guard and len(keys) > 1:
                self._w.write(" AND ")
                self._dialect.write_json_object_test(
                    self._w, write_base, keys[:-1], is_jsonb
                )
            self._w.write(" THEN ")
            write_form()
            self._w.write(" END")
            if negated:
                self._w.write(")")
            return
        parens = negated and (guard or self._dialect.json_path_existence_is_case(keys))
        if parens:
            self._w.write("(")
        if guard:
            self._dialect.write_json_has_guarded(
                self._w, write_base, keys, is_jsonb, write_form
            )
        else:
            write_form()
        if parens:
            self._w.write(")")

    def _loop_element_has_test(self, root: str | None) -> str | None:
        """For ``has()`` whose root is the iteration variable of a
        comprehension over a JSON list: refuse it where the dialect cannot
        write it (Spark), and give the dialect's test that the element is an
        object (``Dialect.element_object_test``), or None. None for any other
        root."""
        if root is None or not self._is_comprehension_var(root):
            return None
        if root not in self._json_element_vars:
            return None
        if not self._dialect.supports_has_on_json_loop_element():
            raise UnsupportedDialectFeatureError(
                "has() of a key of an element of a JSON list in a comprehension"
                " is not supported by this dialect",
                f"{type(self._dialect).__name__} reads a string element holding JSON"
                " text as an object",
            )
        return self._dialect.element_object_test(root)

    def _visit_has(
        self, args: list[Branch], *, top: bool = True, negated: bool = False
    ) -> None:
        if len(args) != 1:
            raise InvalidArgumentsError("has() requires exactly 1 argument")
        arg = args[0]
        # has(a.b) -> a.b IS NOT NULL (or JSON key existence check)
        member_dot = _unwrap_to_data(arg, "member_dot")
        if member_dot:
            table_name = self._get_root_ident(member_dot.children[0])
            field_name = str(member_dot.children[1])
            element_test = self._loop_element_has_test(table_name)
            # Single-level has() against a flat JSONB variable:
            # has(context.host) -> dialect-specific JSON existence check.
            operand_node = _unwrap_to_data(member_dot.children[0], "member_index")
            if (
                self._is_json_variable_root(table_name)
                and _unwrap_to_data(member_dot.children[0], "member_dot") is None
                # After a list index the key is a step of the path below.
                and (operand_node is None or id(operand_node) not in self._json_list_steps)
            ):
                operand = member_dot.children[0]
                is_jsonb = self._json_root_is_jsonb(table_name)

                def write_operand() -> None:
                    self._visit_child(operand)

                self._write_has_guarded(
                    lambda: self._dialect.write_json_existence(
                        self._w, is_jsonb, field_name, write_operand
                    ),
                    write_operand,
                    [field_name],
                    is_jsonb,
                    top=top,
                    negated=negated,
                    element_test=element_test,
                )
                return
            # A path of two or more keys on a JSON variable: a key whose value
            # is JSON null is present, so the path itself is tested.
            root_node, parts = self._collect_json_chain(member_dot)
            root_name = self._get_root_ident(root_node)
            if json_path_reads_nothing(parts):
                # has() through an index that reads nothing fails in CEL:
                # NULL (conformance SPEC.md, "List indexes that read
                # nothing").
                self._dialect.check_json_list_index()
                self._w.write("NULL")
                return
            if self._is_json_variable_root(root_name) and len(parts) >= 2:
                is_jsonb = self._json_root_is_jsonb(root_name)

                def write_root() -> None:
                    self._visit_json_root(root_node)

                self._write_has_guarded(
                    lambda: self._dialect.write_json_path_existence(
                        self._w, is_jsonb, write_root, parts
                    ),
                    write_root,
                    parts,
                    is_jsonb,
                    top=top,
                    negated=negated,
                    element_test=element_test,
                )
                return
            # Check if the parent object (not the field itself) is a JSON field
            # e.g., has(usr.metadata.key) -> usr.metadata ? 'key'
            # but has(usr.metadata) -> usr.metadata IS NOT NULL
            parent_dot = _unwrap_to_data(member_dot.children[0], "member_dot")
            if parent_dot:
                parent_table = self._get_root_ident(parent_dot.children[0])
                parent_field = str(parent_dot.children[1])
                if parent_table and self._is_field_json(parent_table, parent_field):
                    is_jsonb = self._is_field_jsonb(parent_table, parent_field)
                    parent = member_dot.children[0]

                    def write_parent() -> None:
                        self._visit_child(parent)

                    self._write_has_guarded(
                        lambda: self._dialect.write_json_existence(
                            self._w, is_jsonb, field_name, write_parent
                        ),
                        write_parent,
                        [field_name],
                        is_jsonb,
                        top=top,
                        negated=negated,
                    )
                    return
            if table_name and self._is_nested_json_field(member_dot):
                # Nested JSON field existence: table.col.k1.k2...
                if len(parts) >= 3:
                    column = parts[0]
                    # The column through _json_path_base, which checks it as
                    # a column name, as every JSON column base is.
                    write_column, _ = self._json_path_base(
                        root_node, parts, root_is_column=False
                    )
                    is_jsonb = self._is_field_jsonb(table_name, column)
                    keys = parts[1:]
                    self._write_has_guarded(
                        lambda: self._dialect.write_json_path_existence(
                            self._w, is_jsonb, write_column, keys
                        ),
                        write_column,
                        keys,
                        is_jsonb,
                        top=top,
                        negated=negated,
                    )
                    return
                self._build_json_path(member_dot)
                self._w.write(" IS NOT NULL")
                return
        self._visit_child(arg)
        self._w.write(" IS NOT NULL")

    # ---- Type casting ----

    def _visit_type_cast(self, type_name: str, args: list[Branch]) -> None:
        if len(args) != 1:
            raise InvalidArgumentsError(f"{type_name}() requires exactly 1 argument")

        # Special case: int(timestamp) -> EXTRACT(EPOCH FROM ts)::bigint
        if type_name == "int":
            root = self._get_root_ident(args[0])
            if root and self._is_timestamp_field(root, args[0]):
                self._dialect.write_epoch_extract(
                    self._w, lambda: self._visit_child(args[0])
                )
                return

        # A boolean operand needs its own form on some dialects: PostgreSQL
        # cannot cast boolean to bigint, and where there is no boolean type
        # (MySQL, SQLite) a cast to a string gives '1', not 'true'.
        if type_name in ("int", "uint", "string") and self._is_bool_expression(args[0]):
            def write_operand() -> None:
                self._visit_child(args[0])

            if type_name == "string":
                # NOT binds tighter than AND / OR, so anything but a plain
                # reference is parenthesised under it.
                inner = self._unwrap_precedence(args[0])
                atomic = isinstance(inner, Tree) and inner.data in (
                    "ident", "member_dot", "paren_expr", "literal",
                )

                def write_negated() -> None:
                    self._w.write("NOT " if atomic else "NOT (")
                    self._visit_child(args[0])
                    if not atomic:
                        self._w.write(")")

                nullable = _get_literal_token(args[0]) is None
                self._dialect.write_bool_to_string_cast(
                    self._w, write_operand, write_negated, nullable
                )
            else:
                self._dialect.write_bool_to_int_cast(self._w, type_name, write_operand)
            return

        self._w.write("CAST(")
        self._visit_child(args[0])
        self._w.write(" AS ")
        self._dialect.write_type_name(self._w, type_name)
        self._w.write(")")

    # ---- Static type inference ----
    #
    # There is no type checker: an expression's type is known only from its
    # shape (a literal, an operator or function whose result type is fixed) or
    # from a schema that declares the field's type. Anything else - a bare
    # identifier with no schema, a JSON value, a ternary over unknowns - is not
    # recognised, and gets the ordinary form.

    _BOOL_METHODS = frozenset(
        {"startsWith", "endsWith", "contains", "matches", "exists", "all", "exists_one"}
    )
    _BOOL_FUNCTIONS = frozenset({"bool", "has", "matches"})
    _BOOL_TYPE_NAMES = frozenset({"bool", "boolean"})
    _BYTES_TYPE_NAMES = frozenset({"bytes", "bytea", "blob", "binary", "varbinary"})

    _PRECEDENCE_WRAPPERS = (
        "expr", "conditionalor", "conditionaland", "relation", "addition",
        "multiplication", "unary", "member", "primary",
    )

    @classmethod
    def _unwrap_precedence(cls, tree: Branch) -> Branch:
        """Strip single-child precedence wrappers, keeping parentheses. A
        concatenation with the empty literal list is its other operand (``l
        + []`` is ``l``; conformance SPEC.md, "NULL lists in a
        concatenation")."""
        node = tree
        while True:
            while (
                isinstance(node, Tree)
                and len(node.children) == 1
                and node.data in cls._PRECEDENCE_WRAPPERS
            ):
                node = node.children[0]
            other = _concat_without_empty_literal(node)
            if other is None:
                return node
            node = other

    @classmethod
    def _unwrap(cls, tree: Branch) -> Branch:
        """Strip single-child precedence wrappers and parentheses."""
        node = cls._unwrap_precedence(tree)
        while isinstance(node, Tree) and node.data == "paren_expr" and len(node.children) == 1:
            node = cls._unwrap_precedence(node.children[0])
        return node

    def _declared_type(self, node: Branch) -> str | None:
        """The schema-declared type of ``ident`` or ``table.field``,
        lower-cased; None where no schema declares one (no field, or a field
        whose ``type`` is None)."""
        if not isinstance(node, Tree):
            return None
        if node.data == "ident":
            name = str(node.children[0])
            if self._is_comprehension_var(name):
                return None
            for schema in self._schemas.values():
                found = schema.find_field(name)
                if found is not None:
                    return _declared_type_name(found)
            return None
        if node.data == "member_dot" and self._obj_is_bare_root(node.children[0]):
            table = self._get_root_ident(node.children[0])
            if table and not self._is_comprehension_var(table):
                table_schema = self._schemas.get(table)
                found = (
                    table_schema.find_field(str(node.children[1])) if table_schema else None
                )
                if found is not None and not found.repeated:
                    return _declared_type_name(found)
        return None

    @classmethod
    def _constant_condition(cls, tree: Branch) -> bool | None:
        """The value of ``tree`` if it is constant whatever the row: a boolean
        literal, ``x in []``, or ``exists()``/``exists_one()``/``all()`` over
        ``[]`` (conformance SPEC.md, "Empty lists"); otherwise None.
        Parentheses around it are ignored."""
        node = cls._unwrap(tree)
        if not isinstance(node, Tree):
            return None
        if node.data == "literal":
            token = _get_literal_token(node)
            if token is not None and _is_bool_token(token):
                return str(token).lower() == "true"
            return None
        if node.data == "relation" and len(node.children) == 2:
            op = node.children[0]
            if isinstance(op, Tree) and op.data == "relation_in":
                return False if _is_empty_list_literal(node.children[1]) else None
            return None
        if node.data == "member_dot_arg" and len(node.children) == 3:
            method = str(node.children[1])
            if (
                method in _EMPTY_LIST_COMPREHENSIONS
                and len(_children(node.children[2])) == 2
                and _is_empty_list_literal(node.children[0])
            ):
                return _EMPTY_LIST_COMPREHENSIONS[method]
        return None

    def _is_json_value_in_empty_list(self, tree: Branch) -> bool:
        """``x in []`` (parentheses ignored) where ``x`` is a JSON value that
        may be missing: a constant at the top only (SPEC.md, "Missing keys and
        JSON null")."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree) or node.data != "relation" or len(node.children) != 2:
            return False
        op = node.children[0]
        return (
            isinstance(op, Tree)
            and op.data == "relation_in"
            and _is_empty_list_literal(node.children[1])
            and self._is_json_value(op.children[0])
        )

    def _visit_predicate(self, tree: Branch) -> None:
        """Visit an expression used as a boolean predicate: an operand of
        ``AND``/``OR``/``NOT``, a ``CASE WHEN`` condition or a comprehension's
        condition. A constant (``_constant_condition``) goes through
        ``Dialect.write_constant_condition``, a boolean column through
        ``Dialect.write_boolean_field_predicate``."""
        constant = self._constant_condition(tree)
        if constant is not None and not (
            self._is_json_value_in_empty_list(tree) and not self._is_top(tree)
        ):
            self._dialect.write_constant_condition(self._w, constant)
            return
        if not self._is_boolean_field(tree):
            self._visit_child(tree)
            return
        self._dialect.write_boolean_field_predicate(self._w, lambda: self._visit_child(tree))

    def _is_boolean_field(self, tree: Branch) -> bool:
        """Whether ``tree`` is a column reference (``ident``, ``table.field``
        or a path into an object field's ``FieldSchema.schema``) declared
        boolean. ``has()`` is a call, never a column."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree) or node.data not in ("ident", "member_dot"):
            return False
        declared = self._declared_type(node)
        if declared is None and node.data == "member_dot":
            declared = self._object_path_type(node)
        return declared in self._BOOL_TYPE_NAMES

    def _object_path_type(self, node: TreeT) -> str | None:
        """The declared type of ``table.a.b...``, a path through object fields
        (``FieldSchema.schema``) of a schema, lower-cased; None otherwise."""
        found = self._object_path_field(node)
        if found is None or found.repeated:
            return None
        return _declared_type_name(found)

    def _object_path_field(self, node: Branch) -> FieldSchema | None:
        """The field that ``table.a.b...`` names, through object fields
        (``FieldSchema.schema``) of a schema, or ``v.a.b...`` for an iteration
        variable over a repeated field whose ``schema`` describes one element.
        Only the last step may be repeated. None for anything else."""
        names: list[str] = []
        cur: Branch = node
        while True:
            cur = self._unwrap(cur)
            if isinstance(cur, Tree) and cur.data == "member_dot":
                names.append(str(cur.children[1]))
                cur = cur.children[0]
                continue
            break
        if not (isinstance(cur, Tree) and cur.data == "ident"):
            return None
        root = str(cur.children[0])
        if not names:
            return None
        if self._is_comprehension_var(root):
            fields = self._iter_var_fields.get(root)
            if fields is None:
                return None
        else:
            if self._is_json_variable_root(root):
                return None
            schema = self._schemas.get(root)
            if schema is None:
                return None
            fields = schema.fields
        names.reverse()
        found: FieldSchema | None = None
        for i, name in enumerate(names):
            found = next((f for f in fields if f.name == name), None)
            if found is None or found.is_json or found.is_jsonb:
                return None
            if found.repeated and i != len(names) - 1:
                return None
            fields = found.schema
        return found

    def _is_bool_expression(self, tree: Branch) -> bool:
        """True if the expression is known to be boolean."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree):
            return False
        data, children = node.data, node.children
        if data == "literal":
            token = children[0] if children else None
            return isinstance(token, Token) and _is_bool_token(token)
        if data in ("conditionalor", "conditionaland", "relation"):
            return len(children) == 2  # ||, &&, a comparison or `in`
        if data == "expr":  # ternary: cond ? a : b
            return len(children) == 3 and all(self._is_bool_expression(c) for c in children[1:])
        if data == "unary":
            head = children[0] if children else None
            return isinstance(head, Tree) and head.data == "unary_not"
        if data == "member_dot_arg":
            return len(children) > 1 and str(children[1]) in self._BOOL_METHODS
        if data == "ident_arg":
            return bool(children) and str(children[0]) in self._BOOL_FUNCTIONS
        return self._declared_type(node) in self._BOOL_TYPE_NAMES

    def _is_bytes_expression(self, tree: Branch) -> bool:
        """True if the expression is known to be a bytes value."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree):
            return False
        if node.data == "literal":
            token = node.children[0] if node.children else None
            return isinstance(token, Token) and _is_bytes_token(token)
        if node.data == "ident_arg":
            return bool(node.children) and str(node.children[0]) == "bytes"
        return self._declared_type(node) in self._BYTES_TYPE_NAMES

    _INT_TYPE_NAMES = frozenset(
        {"int", "integer", "bigint", "smallint", "tinyint", "int64", "int32", "uint", "long"}
    )

    def _is_int_expression(self, tree: Branch) -> bool:
        """True if the expression is known to be an integer: an int or uint
        literal, ``int(x)``, ``size(x)`` or ``x.size()``, a timestamp
        accessor (``x.getSeconds()``), a column declared with an integer
        type, a negation of one, or ``*``, ``/``, ``%``, ``+`` or ``-`` of
        two, or a value of a JSON variable whose values are ints. Memoized,
        so that asking at every level of nested arithmetic stays linear."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree):
            return False
        key = (id(node), frozenset(self._comprehension_vars))
        found = self._int_memo.get(key)
        if found is None:
            found = self._int_memo[key] = self._infer_int(node)
        return found

    def _infer_int(self, node: TreeT) -> bool:
        """``_is_int_expression`` of an unwrapped node, uncached."""
        data, children = node.data, node.children
        if data == "literal":
            token = children[0] if children else None
            return isinstance(token, Token) and (_is_int_token(token) or _is_uint_token(token))
        if data == "ident_arg":
            return bool(children) and str(children[0]) in ("int", "uint", "size")
        if data == "member_dot_arg" and len(children) > 1:
            method = str(children[1])
            return method == "size" or method in self._ACCESSOR_PARTS
        if data == "expr" and len(children) == 3:
            # c ? a : b with two int results.
            return self._is_int_expression(children[1]) and self._is_int_expression(children[2])
        if data == "unary" and len(children) == 2:
            head = children[0]
            return (
                isinstance(head, Tree)
                and head.data == "unary_neg"
                and self._is_int_expression(children[1])
            )
        if data in ("multiplication", "addition") and len(children) == 2:
            op_node, rhs = children
            return (
                isinstance(op_node, Tree)
                and bool(op_node.children)
                and self._is_int_expression(op_node.children[0])
                and self._is_int_expression(rhs)
            )
        if data in ("member_dot", "member_index") and self._is_json_int_access(node):
            return True
        return self._declared_type(node) in self._INT_TYPE_NAMES

    def _is_json_int_access(self, tree: Branch) -> bool:
        """True if ``tree`` is a value of a JSON variable whose values are
        ints (``map<string,int>``), or an element of a list of ints in one
        (``map<string,list<int>>``)."""
        if self._json_element_number_type(tree) in ("int", "uint"):
            return True
        node = self._unwrap_precedence(tree)
        if not isinstance(node, Tree) or node.data not in ("member_dot", "member_index"):
            return False
        root_node, parts = self._collect_json_chain(node)
        root = self._get_root_ident(root_node)
        return (
            root is not None
            and self._is_json_variable_root(root)
            and self._json_value_type(root, parts) in ("int", "uint")
        )

    # ---- Timestamp functions ----

    def _visit_timestamp_func(self, args: list[Branch]) -> None:
        if len(args) == 1:
            # timestamp("2021-01-01T00:00:00Z") -> CAST('...' AS TIMESTAMP WITH TIME ZONE)
            digits = self._timestamp_literal_fraction_digits(args[0])
            if digits is not None:
                # A literal's form may depend on its fraction of a second
                # (the conformance suite's SPEC.md, "Timestamp literals").
                self._dialect.write_timestamp_literal_cast(
                    self._w,
                    lambda: self._visit_child(args[0]),
                    digits,
                )
            elif self._is_timestamp_expression(args[0]):
                # timestamp(x) of a timestamp is x alone: a cast is not the
                # identity everywhere (MySQL's DATETIME rounds the fraction,
                # SQLite's datetime() drops it; conformance SPEC.md,
                # "Timestamp literals").
                node = self._unwrap(args[0])
                parens = isinstance(node, Tree) and node.data == "addition"
                if parens:
                    self._w.write("(")
                self._visit_child(args[0])
                if parens:
                    self._w.write(")")
            elif self._is_int_expression(args[0]):
                # timestamp(n) of an int is n seconds after the Unix epoch
                # (conformance SPEC.md, "Timestamps from numbers").
                self._dialect.write_timestamp_from_unix_seconds(
                    self._w, lambda: self._write_with_json_int_cast(args[0])
                )
            else:
                self._dialect.write_timestamp_cast(
                    self._w, lambda: self._visit_child(args[0])
                )
        elif len(args) == 2:
            # timestamp(datetime_expr, timezone) -> expr AT TIME ZONE tz
            self._visit_child(args[0])
            self._w.write(" AT TIME ZONE ")
            self._visit_child(args[1])
        else:
            raise InvalidArgumentsError("timestamp() requires 1 or 2 arguments")

    def _write_with_json_int_cast(self, tree: Branch) -> None:
        """Visit ``tree`` with a JSON int anywhere in its arithmetic cast to
        the dialect's integer type (``_json_int_cast``)."""
        saved = self._json_int_cast
        self._json_int_cast = True
        try:
            self._visit_child(tree)
        finally:
            self._json_int_cast = saved

    def _timestamp_literal_fraction_digits(self, arg: Branch) -> int | None:
        """The number of digits of the fraction of a second (``_fraction_digits``)
        of ``arg`` if it is a string literal, the argument of a timestamp
        literal ``timestamp("...")``; otherwise None."""
        token = _get_literal_token(arg)
        if token is None or not _is_string_token(token):
            return None
        raw = _strip_quotes(str(token))
        if not str(token).startswith(("r'", 'r"', "R'", 'R"')):
            raw = self._process_escapes(raw)
        return _fraction_digits(raw)

    def _visit_duration_func(self, args: list[Branch]) -> None:
        if len(args) != 1:
            raise InvalidArgumentsError("duration() requires exactly 1 argument")
        token = _get_literal_token(args[0])
        if not token or not _is_string_token(token):
            raise InvalidArgumentsError("duration() requires a string literal argument")
        raw = _strip_quotes(str(token))
        if not str(token).startswith(("r'", 'r"', "R'", 'R"')):
            raw = self._process_escapes(raw)
        value, unit = self._parse_duration(raw)
        self._dialect.write_duration(self._w, value, unit)

    def _visit_interval_func(self, args: list[Branch]) -> None:
        if len(args) != 2:
            raise InvalidArgumentsError("interval() requires exactly 2 arguments")
        # interval(value, UNIT) - UNIT is an identifier
        unit_token = _get_literal_token(args[1])
        if unit_token:
            unit = str(unit_token)
        else:
            # Try to get the identifier directly
            ident_node = _unwrap_to_data(args[1], "ident")
            if ident_node:
                unit = str(ident_node.children[0])
            else:
                raise InvalidArgumentsError("interval() requires a unit identifier")
        value_token = _get_literal_token(args[0])
        if (
            not self._parameterize
            and value_token is not None
            and str(value_token).isdigit()
        ):
            # A quantity written into the SQL as a plain non-negative integer.
            self._dialect.write_interval_literal(self._w, str(value_token), unit)
            return
        self._dialect.write_interval(
            self._w,
            lambda: self._visit_child(args[0]),
            unit,
        )

    def _visit_datetime_constructor(self, func_name: str, args: list[Branch]) -> None:
        """Handle date(), time(), datetime() constructors."""
        if func_name == "time" and len(args) == 1:
            self._dialect.write_time_constructor(self._w, lambda: self._visit_child(args[0]))
            return
        self._w.write(func_name.upper())
        self._w.write("(")
        for i, arg in enumerate(args):
            if i > 0:
                self._w.write(", ")
            self._visit_child(arg)
        self._w.write(")")

    def _visit_current_datetime(self, func_name: str, args: list[Branch]) -> None:
        self._w.write(func_name.upper())
        self._w.write("(")
        for i, arg in enumerate(args):
            if i > 0:
                self._w.write(", ")
            self._visit_child(arg)
        self._w.write(")")

    _ACCESSOR_PARTS = {
        "getFullYear": "YEAR",
        "getMonth": "MONTH",
        "getDate": "DAY",
        "getDayOfMonth": "DAY",
        "getHours": "HOUR",
        "getMinutes": "MINUTE",
        "getSeconds": "SECOND",
        "getMilliseconds": "MILLISECONDS",
        "getDayOfYear": "DOY",
        "getDayOfWeek": "DOW",
    }
    # Accessors whose dialect value counts from 1 where CEL counts from 0.
    _ZERO_BASED_ACCESSORS = frozenset({"getMonth", "getDayOfMonth", "getDayOfYear"})

    def _write_accessor(
        self,
        w: StringIO,
        method_name: str,
        write_obj: WriteFunc,
        write_tz: WriteFunc | None,
    ) -> None:
        """Write the SQL of a timestamp accessor to ``w``."""
        part = self._ACCESSOR_PARTS.get(method_name)
        if not part:
            raise UnsupportedExpressionError(f"unsupported timestamp method: {method_name}")
        self._dialect.write_extract(w, part, write_obj, write_tz)
        if method_name in self._ZERO_BASED_ACCESSORS:
            w.write(" - 1")

    def _accessor_is_compound(self, method_name: str, has_tz: bool) -> bool:
        """True if the accessor's SQL is more than one term on this dialect.

        The accessor is written with placeholder operands, so the answer depends
        only on the dialect's form (``EXTRACT(MONTH FROM x) - 1`` is two terms,
        ``EXTRACT(YEAR FROM x)`` and BigQuery's ``(EXTRACT(DAYOFWEEK FROM x) - 1)``
        are one), never on the operand or the time zone text.
        """
        probe = StringIO()

        def write_obj() -> None:
            probe.write("x")

        def write_tz() -> None:
            probe.write("z")

        self._write_accessor(probe, method_name, write_obj, write_tz if has_tz else None)
        return _has_top_level_operator(probe.getvalue())

    def _visit_timestamp_extract(
        self,
        obj: Branch,
        method_name: str,
        args: list[Branch],
        *,
        arithmetic_operand: bool = False,
    ) -> None:
        """Handle timestamp accessors: getFullYear(), getMonth(), etc.

        With ``arithmetic_operand`` the accessor is an operand of ``+ - * /`` or
        unary minus, and a form of more than one term is put in parentheses.
        """
        if not args and method_name in self._DURATION_ACCESSORS and self._is_duration_operand(obj):
            self._visit_duration_accessor(obj, method_name, arithmetic_operand=arithmetic_operand)
            return

        write_tz: WriteFunc | None = None
        if args:
            def write_tz() -> None:
                self._visit_child(args[0])

        # In an operand of integer / where the accessor's SQL is not an
        # integer (PostgreSQL's EXTRACT is numeric), it is cast to the integer
        # type, one term: CAST(EXTRACT(MONTH FROM x) - 1 AS BIGINT) / 2.
        cast = self._accessor_int_cast
        wrap = (
            not cast
            and arithmetic_operand
            and self._accessor_is_compound(method_name, bool(args))
        )
        if cast:
            self._w.write("CAST(")
        elif wrap:
            self._w.write("(")
        # The value is a function argument (EXTRACT(MONTH FROM x),
        # strftime('%m', x)), where nothing outside binds to it, so CEL's
        # parentheses around it are dropped. With a time zone it is followed
        # by AT TIME ZONE, which binds more tightly than + and -, so they stay.
        value = obj if write_tz is not None else self._unwrap(obj)
        self._accessor_int_cast = False
        try:
            self._write_accessor(
                self._w, method_name, lambda: self._visit_child(value), write_tz
            )
        finally:
            self._accessor_int_cast = cast
        if cast:
            self._w.write(" AS ")
            self._dialect.write_type_name(self._w, "int")
            self._w.write(")")
        elif wrap:
            self._w.write(")")

    # The duration accessors, and the unit each counts in.
    _DURATION_ACCESSORS = {
        "getHours": "HOUR",
        "getMinutes": "MINUTE",
        "getSeconds": "SECOND",
        "getMilliseconds": "MILLISECOND",
    }

    def _is_duration_operand(self, tree: Branch) -> bool:
        """Whether ``tree`` is a duration an accessor reads as a total: a
        duration value (``_is_duration_value``) or the difference of two
        timestamps."""
        if self._is_duration_value(tree):
            return True
        node = self._unwrap(tree)
        if not (isinstance(node, Tree) and node.data == "addition" and len(node.children) == 2):
            return False
        op_node, rhs = node.children
        return (
            isinstance(op_node, Tree)
            and op_node.data == "addition_sub"
            and bool(op_node.children)
            and self._is_timestamp_expression(op_node.children[0])
            and self._is_timestamp_expression(rhs)
        )

    def _visit_duration_accessor(
        self, obj: Branch, method_name: str, *, arithmetic_operand: bool
    ) -> None:
        """``d.getHours()`` and the like of a duration ``d``: the whole number
        of units in it, truncated toward zero (``Dialect.write_duration_total``;
        conformance SPEC.md, "Duration accessors")."""
        value = self._unwrap(obj)
        compound = isinstance(value, Tree) and value.data in ("addition", "expr")
        start = self._w.tell()
        # The duration is not an operand of the division.
        saved = (self._accessor_int_cast, self._duration_int_cast)
        self._accessor_int_cast = self._duration_int_cast = False
        try:
            self._dialect.write_duration_total(
                self._w,
                self._DURATION_ACCESSORS[method_name],
                lambda: self._visit_child(value),
                compound=compound,
            )
        finally:
            self._accessor_int_cast, self._duration_int_cast = saved
        text = self._w.getvalue()[start:]
        # In an operand of integer / or %, a total that is not an integer
        # (PostgreSQL's numeric, DuckDB's DOUBLE) is cast, so that the
        # division truncates.
        cast = self._duration_int_cast and not self._dialect.duration_total_is_integer()
        if cast or (arithmetic_operand and _has_top_level_operator(text)):
            self._w.seek(start)
            self._w.truncate()
            if cast:
                self._w.write(f"CAST({text} AS ")
                self._dialect.write_type_name(self._w, "int")
                self._w.write(")")
            else:
                self._w.write(f"({text})")

    @staticmethod
    def _is_unary_minus(node: Branch) -> bool:
        return (
            isinstance(node, Tree)
            and node.data == "unary"
            and len(node.children) == 2
            and isinstance(node.children[0], Tree)
            and node.children[0].data == "unary_neg"
        )

    def _unary_minus_is_compound(self) -> bool:
        """True if the dialect's unary minus is more than one term, decided by
        writing it with a placeholder operand (as ``_accessor_is_compound``)."""
        probe = StringIO()

        def write_operand() -> None:
            probe.write("x")

        self._dialect.write_unary_minus(probe, write_operand)
        return _has_top_level_operator(probe.getvalue())

    def _is_accessor_call(self, node: TreeT) -> bool:
        """True if ``node`` is a timestamp accessor call such as ``x.getMonth()``."""
        return (
            node.data == "member_dot_arg"
            and len(node.children) > 1
            and str(node.children[1]) in self._ACCESSOR_PARTS
        )

    def _visit_arithmetic_operand(
        self, tree: Branch, *, tight: bool = False, other: Branch | None = None
    ) -> None:
        """Visit an operand of ``+ - * /`` or unary minus.

        A timestamp accessor whose SQL is more than one term gets parentheses,
        so ``x.getMonth() * 2`` is ``(EXTRACT(MONTH FROM x) - 1) * 2``.
        ``tight`` is True for an operand of ``* /`` or unary minus, which bind
        more tightly than ``+``; ``other`` is the other operand of ``+ -``.

        A JSON value read as text is a JSON number as an operand of ``* /``
        or unary minus, which CEL defines only for numbers, and as an operand
        of ``+ -`` whose other operand says it is a number (``_says_number``).
        A JSON number is parenthesized as an operand of ``* /`` or unary
        minus on every dialect (SPEC.md, "JSON numbers"), so ``m.k * 2`` is
        ``((m->>'k')::numeric) * 2`` and never ``(m->>'$.k') + 0 * 2``.
        """
        node = self._unwrap_precedence(tree)
        as_number = self._is_json_text_access(node) and (
            tight or (other is not None and self._says_number(other))
        )
        if (
            self._json_int_cast
            and self._dialect.json_int_is_one_term()
            and self._is_json_int_access(node)
        ):
            # A cast is one term: CAST(x->>'k' AS BIGINT) / 2.
            self._visit_child(tree)
            return
        if as_number or self._is_json_number_access(node):
            if tight:
                self._w.write("(")
            if as_number:
                self._write_as_json_number(tree)
            else:
                self._visit_child(tree)
            if tight:
                self._w.write(")")
            return
        if self._is_unary_minus(node) and self._unary_minus_is_compound():
            # OpenSearch's 0 - x is two terms: a - (0 - x), (0 - x) * 2.
            self._w.write("(")
            self._visit_child(tree)
            self._w.write(")")
            return
        if isinstance(node, Tree) and self._is_accessor_call(node):
            args = _children(node.children[2] if len(node.children) > 2 else None)
            self._depth += 1
            try:
                self._check_limits()
                self._visit_timestamp_extract(
                    node.children[0], str(node.children[1]), args, arithmetic_operand=True
                )
            finally:
                self._depth -= 1
            return
        self._write_json_safe_operand(tree, lambda: self._visit_child(tree), bare_json=False)

    def _parse_duration(self, duration_str: str) -> tuple[int, str]:
        """Parse a Go-style duration string into (value, SQL_UNIT).

        Follows Go's ``time.ParseDuration``: an optional sign, then one or more
        ``<decimal><unit>`` terms (``ns``, ``us``/``µs``, ``ms``, ``s``, ``m``,
        ``h``), or a bare ``0``. The whole string must parse. The result uses
        the largest unit that represents the duration exactly; a duration that
        is not a whole number of nanoseconds is rejected, and one that is not
        a whole number of ``Dialect.duration_resolution_ns`` is refused with
        ``UnsupportedDialectFeatureError``.
        """
        invalid = InvalidDurationError(
            "invalid duration value",
            f"cannot parse duration: {duration_str}",
        )
        body = duration_str
        negative = False
        if body[:1] in ("+", "-"):
            negative = body[0] == "-"
            body = body[1:]

        total = Fraction(0)
        if body != "0":
            if not _DURATION_RE.fullmatch(body):
                raise invalid
            for m in _DURATION_TERM_RE.finditer(body):
                total += Fraction(m.group(1)) * _DURATION_UNIT_NS[m.group(2)]
        if total.denominator != 1:
            raise invalid
        total_ns = -total.numerator if negative else total.numerator
        resolution = self._dialect.duration_resolution_ns()
        if total_ns % resolution != 0:
            # INTERVAL 1 NANOSECOND adds nothing where the engine keeps
            # microseconds, and SQLite computes to the millisecond
            # (conformance SPEC.md, "Durations finer than a dialect keeps").
            raise UnsupportedDialectFeatureError(
                "duration finer than this dialect keeps is not supported",
                f"duration {duration_str!r} is not a whole number of "
                f"{resolution} nanoseconds, the finest {type(self._dialect).__name__} keeps",
            )

        # Find the largest unit that represents the duration exactly
        for ns_per_unit, unit in _DURATION_SQL_UNITS:
            if total_ns % ns_per_unit == 0:
                return total_ns // ns_per_unit, unit
        return total_ns, "NANOSECOND"

    # ---- Comprehensions ----

    def _visit_comprehension(
        self,
        source: Branch,
        macro_name: str,
        args: list[Branch],
        *,
        negated: bool = False,
        top: bool = False,
        under_not: bool = False,
        top_not_operand: bool = False,
        value: bool = False,
        operand: bool = False,
    ) -> None:
        """Handle comprehension macros: all, exists, exists_one, map, filter.

        ``negated`` (only from ``_visit_negated``) writes the negation of
        ``exists()`` where the dialect writes it as a field predicate. ``top``
        is True for a condition at the top (see ``_top_nodes``),
        ``under_not`` for the operand of ``NOT``, ``top_not_operand`` for the
        operand of a ``NOT`` at the top (see ``_top_not_operands``), and
        ``value`` where the comprehension is a value (see ``_value_depth``),
        and ``operand`` where it is an operand of a comparison or ``in`` (see
        ``_relation_operands``).
        """
        if self._comprehension_depth >= MAX_COMPREHENSION_DEPTH:
            raise MaxComprehensionDepthExceededError(
                "comprehension nesting depth exceeded",
                f"depth {self._comprehension_depth} exceeds limit {MAX_COMPREHENSION_DEPTH}",
            )
        if (
            macro_name in _EMPTY_LIST_COMPREHENSIONS
            and len(args) == 2
            and _is_empty_list_literal(source)
        ):
            # Over [] the macro is a constant (SPEC.md, "Empty lists"); where
            # it is a condition, _visit_predicate has written it already.
            self._w.write("TRUE" if _EMPTY_LIST_COMPREHENSIONS[macro_name] else "FALSE")
            return
        if self._dialect.exists_as_field_predicate():
            if macro_name != "exists":
                raise _unsupported_comprehension(
                    self._dialect, f"{macro_name}() has no form without a subquery"
                )
            self._comprehension_depth += 1
            try:
                self._write_exists_as_field_predicate(
                    source, args, negated=negated, top=top, value=value
                )
            finally:
                self._comprehension_depth -= 1
            return
        if negated:
            raise _unsupported_comprehension(self._dialect, "a negated exists()")
        if self._dialect.comprehensions_as_lambdas():
            self._comprehension_depth += 1
            try:
                self._write_lambda_comprehension(
                    source, macro_name, args, top=top, under_not=under_not, operand=operand
                )
            finally:
                self._comprehension_depth -= 1
            return

        if macro_name in ("exists_one", "map", "filter") and (
            not self._dialect.supports_subquery_expressions()
        ):
            raise UnsupportedDialectFeatureError(
                f"{macro_name}() is not supported by this dialect",
                f"{macro_name}() needs a subquery used as a value, which "
                f"{type(self._dialect).__name__} does not support",
            )
        self._comprehension_depth += 1
        try:
            if macro_name == "all":
                self._visit_comp_all(source, args, top=top, under_not=under_not)
            elif macro_name == "exists":
                self._visit_comp_exists(
                    source, args, top=top, under_not=under_not, top_not_operand=top_not_operand
                )
            elif macro_name == "exists_one":
                self._visit_comp_exists_one(
                    source, args, top=top, under_not=under_not, operand=operand
                )
            elif macro_name == "map":
                if len(args) == 3:
                    self._visit_comp_map_filter(source, args)
                else:
                    self._visit_comp_map(source, args)
            elif macro_name == "filter":
                self._visit_comp_filter(source, args)
            else:
                raise UnsupportedExpressionError(f"unsupported comprehension: {macro_name}")
        finally:
            self._comprehension_depth -= 1

    # ---- Comprehensions as higher-order functions (Dialect.comprehensions_as_lambdas) ----

    def _write_lambda_comprehension(
        self,
        source: Branch,
        macro_name: str,
        args: list[Branch],
        *,
        top: bool,
        under_not: bool,
        operand: bool = False,
    ) -> None:
        """A comprehension as a higher-order function (conformance SPEC.md,
        "Comprehensions on Spark").

        ``exists()`` is ``exists(L, x -> p)``, with ``p`` at the top only
        where the ``exists()`` is: away from the top a NULL predicate on an
        element makes it NULL, so ``x == v`` is ``x <=> v`` there.
        ``all()`` is ``forall(L, x -> p)``, ``p`` never at the top. Both are
        NULL for a NULL list, so neither takes a list guard. ``exists_one()``
        is ``array_size(filter(L, x -> p)) = 1``, with no list guard either:
        ``array_size()`` of a NULL array is NULL (``size()`` would be -1
        without ANSI mode). Over a list of objects whose predicate reads a
        field of the element it is ``CASE WHEN forall(L, x -> (p) IS NOT
        NULL) THEN ... END`` wherever it is.
        ``map()`` is ``transform(L, x -> e)`` (``transform(filter(L, x -> p),
        x -> e)`` with a filter) and ``filter()`` is ``filter(L, x -> p)``.
        """
        if macro_name == "map":
            if len(args) not in (2, 3):
                raise InvalidArgumentsError("map() requires 2 or 3 arguments")
        elif macro_name in ("all", "exists", "exists_one", "filter"):
            if len(args) != 2:
                raise InvalidArgumentsError(f"{macro_name}() requires exactly 2 arguments")
        else:
            raise UnsupportedExpressionError(f"unsupported comprehension: {macro_name}")
        iter_var = self._get_ident_name(args[0])
        body = args[1:]

        def write_list() -> None:
            json_source = self._json_array_source(source)
            if json_source is not None:
                write_array = json_source[0]
                self._dialect.write_json_array_as_list(self._w, lambda: write_array(True))
            else:
                # A function argument: no parentheses of its own.
                self._visit_child(self._unwrap(source))

        def call(
            func: str,
            write_lst: Callable[[], None],
            write_body: Callable[[], None],
            *,
            below_exists: bool = False,
        ) -> None:
            # The list is written before the variable is bound: it is read
            # in the scope around the lambda, where neither this variable nor
            # (for an exists() away from the top) its <=> rule applies:
            # ![null].map(x, x == e).exists(x, !x) keeps x = e in transform().
            # In the body the variable shadows an outer exists() variable of
            # the same name, and is one itself only with ``below_exists``.
            self._w.write(f"{func}(")
            write_lst()
            self._w.write(f", {iter_var} -> ")
            self._bind_iter_var(iter_var, source, body)
            saved = self._below_exists_vars
            self._below_exists_vars = [v for v in saved if v != iter_var]
            if below_exists or saved:
                # Every lambda inside an exists() away from the top or a
                # forall() is under the rule, and so is its element.
                self._below_exists_vars.append(iter_var)
            try:
                write_body()
            finally:
                self._below_exists_vars = saved
                self._unbind_iter_var(iter_var)
            self._w.write(")")

        def predicate(at_top: bool) -> Callable[[], None]:
            return lambda: self._visit_condition(args[1], top=at_top)

        if macro_name == "exists":
            call("exists", write_list, predicate(top), below_exists=not top)
        elif macro_name == "all":
            call("forall", write_list, predicate(False), below_exists=True)
        elif macro_name == "filter":
            self._write_lambda_filter(source, args, call, write_list, predicate(True))
        elif macro_name == "map":
            write_src = write_list
            if len(args) == 3:
                def write_src() -> None:
                    call("filter", write_list, predicate(True))
            call("transform", write_src, lambda: self._visit_child(args[-1]))
        else:
            # The count is taken only where the predicate is decided on
            # every element, wherever the predicate can be NULL where CEL
            # fails, as for filter(), which counts.
            objects = (
                self._reads_field_of(iter_var, [args[1]])
                and self._json_array_source(source) is not None
            ) or not self._predicate_cannot_fail(args[1], iter_var)
            # ``array_size(...) = 1`` is parenthesized as the operand of NOT
            # or of a comparison: ``active = (array_size(...) = 1)``, not
            # ``active = array_size(...) = 1``, which compares a boolean with
            # an integer.
            parens = under_not or (operand and not objects)
            if parens:
                self._w.write("(")
            if objects:
                def all_decided() -> None:
                    self._w.write("(")
                    self._visit_predicate(args[1])
                    self._w.write(") IS NOT NULL")

                self._w.write("CASE WHEN ")
                call("forall", write_list, all_decided)
                self._w.write(" THEN ")
            self._w.write("array_size(")
            call("filter", write_list, predicate(True))
            self._w.write(") = 1")
            if objects:
                self._w.write(" END")
            if parens:
                self._w.write(")")

    def _predicate_cannot_fail(self, pred: Branch, iter_var: str) -> bool:
        """Whether the predicate ``pred`` of a Spark ``filter()`` or
        ``exists_one()`` over ``iter_var`` is never NULL where CEL fails
        (conformance SPEC.md, "Comprehensions on Spark", "A predicate that
        can be NULL where CEL fails"), read from its form: a boolean literal,
        ``==`` or ``!=`` whose operands are each a literal, a column or an
        element (``_is_plain_operand``), or ``!``, ``&&`` and ``||`` of such
        predicates. Anything else can be NULL there and takes
        ``aggregate()`` or the ``forall()`` guard. Iterative; each node is
        read once."""
        pending: list[Branch] = [pred]
        while pending:
            node = self._unwrap(pending.pop())
            if not isinstance(node, Tree):
                return False
            tok = _get_literal_token(node)
            if tok is not None:
                if not _is_bool_token(tok):
                    return False
                continue
            children = node.children
            if node.data in ("conditionalor", "conditionaland") and len(children) == 2:
                pending.extend(children)
                continue
            if (
                node.data == "unary"
                and len(children) == 2
                and isinstance(children[0], Tree)
                and children[0].data == "unary_not"
            ):
                pending.append(children[1])
                continue
            if (
                node.data == "relation"
                and len(children) == 2
                and isinstance(children[0], Tree)
                and children[0].data in ("relation_eq", "relation_ne")
                and len(children[0].children) == 1
            ):
                if not (
                    self._is_plain_operand(children[0].children[0], iter_var)
                    and self._is_plain_operand(children[1], iter_var)
                ):
                    return False
                continue
            return False
        return True

    def _is_plain_operand(self, tree: Branch, iter_var: str) -> bool:
        """An operand of ``==`` or ``!=`` on which CEL's comparison never
        fails and whose NULL is CEL's ``null``: a literal (``null``
        included), an element (``iter_var``, or the iteration variable of a
        comprehension around it), or a column (``_is_null_column``: a
        variable of the environment, or a field of a row-typed variable).
        ``iter_var`` may not be bound yet, so it is read here, and a field
        of it is not a column."""
        node = self._unwrap(tree)
        if _get_literal_token(node) is not None:
            return True
        if not isinstance(node, Tree):
            return False
        if node.data == "ident":
            name = str(node.children[0])
            if name == iter_var or self._is_comprehension_var(name):
                return True
            return self._is_null_column(node)
        if node.data == "member_dot":
            root = self._get_root_ident(node.children[0])
            if root is None or root == iter_var or self._is_comprehension_var(root):
                return False
            return self._is_null_column(node)
        return False

    def _write_lambda_filter(
        self,
        source: Branch,
        args: list[Branch],
        call: Callable[..., None],
        write_list: Callable[[], None],
        write_predicate: Callable[[], None],
    ) -> None:
        """``filter(L, x -> p)``; where ``p`` has a failure test, or reads a
        field of an element of a list of objects, the single-pass
        ``aggregate(L, CAST(array() AS ARRAY<T>), (__result__, x) -> CASE p
        WHEN TRUE THEN concat(__result__, array(x)) WHEN FALSE THEN __result__
        END)``: ``filter()`` drops an element on which ``p`` is NULL, where
        CEL fails, and the aggregate is NULL there (conformance SPEC.md,
        "Comprehensions on Spark"). Whether ``p`` has a test is known once it
        is written, so the filter is written first and, if it has one, its
        list and predicate are moved into the aggregate as written, each
        once, so that nested filters grow linearly."""
        iter_var = self._get_ident_name(args[0])
        objects = (
            self._reads_field_of(iter_var, [args[1]])
            and self._json_array_source(source) is not None
        )
        start = self._w.tell()
        # Only the failure tests of the predicate count: those written in the
        # list it filters (an inner filter(), already guarded) do not.
        predicate_tests = 0
        spans: dict[str, int] = {}

        def marked_list() -> None:
            spans["list_start"] = self._w.tell()
            spans["list_params_start"] = len(self._parameters)
            write_list()
            spans["list_end"] = self._w.tell()
            spans["list_params_end"] = len(self._parameters)

        def counted_predicate() -> None:
            nonlocal predicate_tests
            before = self._failure_tests_written
            spans["pred_start"] = self._w.tell()
            write_predicate()
            spans["pred_end"] = self._w.tell()
            predicate_tests += self._failure_tests_written - before

        call("filter", marked_list, counted_predicate)
        if (
            not objects
            and predicate_tests == 0
            and self._predicate_cannot_fail(args[1], iter_var)
        ):
            return
        text = self._w.getvalue()
        list_sql = text[spans["list_start"] : spans["list_end"]]
        predicate_sql = text[spans["pred_start"] : spans["pred_end"]]
        self._w.seek(start)
        self._w.truncate()
        self._w.write(f"aggregate({list_sql}, ")
        element_type = self._lambda_element_type(source)
        if element_type is not None:
            self._dialect.write_empty_typed_array(self._w, element_type)
        else:
            # An empty array of the list's own type, where its element type
            # cannot be named (a list of rows).
            self._w.write(f"slice({list_sql}, 1, 0)")
            self._repeat_parameters(spans["list_params_start"], spans["list_params_end"])
        acc = self._accumulator_name(iter_var, (source, args[1]))
        self._w.write(
            f", ({acc}, {iter_var}) -> CASE {predicate_sql}"
            f" WHEN TRUE THEN concat({acc}, array({iter_var}))"
            f" WHEN FALSE THEN {acc} END)"
        )
        self._check_limits()

    def _repeat_parameters(self, start: int, end: int) -> None:
        """SQL already written, whose parameters are ``parameters[start:end]``,
        has just been written again as text, right after the parameters'
        own SQL: with positional placeholders (``?``) its values are bound
        again, after the first ones; numbered placeholders already name
        them."""
        if end <= start or not self._positional_placeholders():
            return
        repeated = self._parameters[start:end]
        self._parameters[end:end] = repeated
        self._param_count += len(repeated)

    def _positional_placeholders(self) -> bool:
        """Whether the dialect's placeholders are positional, the same text
        for every index."""
        first, second = StringIO(), StringIO()
        self._dialect.write_param_placeholder(first, 1)
        self._dialect.write_param_placeholder(second, 2)
        return first.getvalue() == second.getvalue()

    def _accumulator_name(self, iter_var: str, parts: Sequence[Branch]) -> str:
        """The name of a Spark ``filter()`` accumulator: ``__result__``, or
        the first of ``__result_1__``, ``__result_2__``, ... that is not
        taken. A name is taken by the iteration variable, by an identifier
        the list or the predicate (``parts``) references (a column, a field
        of a row), or by an enclosing iteration variable, a parameter of a
        lambda around the ``aggregate()``. Names are compared without regard
        to ASCII case, as Spark resolves lambda parameters and columns
        (``_names_like_accumulator`` gives them case-folded). A lambda inside the parts binds
        its own accumulator, which does not count (conformance SPEC.md,
        "Comprehensions on Spark"). Names of that form are rare, so the
        parts are read only where the expression has one."""
        if self._accumulator_like_names is None and self._root_tree is not None:
            self._accumulator_like_names = self._names_like_accumulator(self._root_tree)
        taken = {_fold_case(name) for name in (iter_var, *self._comprehension_vars)}
        if self._accumulator_like_names is None or self._accumulator_like_names:
            for part in parts:
                taken |= self._names_like_accumulator(part)
        name, n = "__result__", 0
        while name in taken:
            n += 1
            name = f"__result_{n}__"
        return name

    def _names_like_accumulator(self, tree: Branch | None) -> set[str]:
        """The identifiers and field names in ``tree``, as the SQL names them
        (column aliases resolved), of the form ``__result...__`` in any
        case, case-folded.
        Iterative."""
        found: set[str] = set()
        pending: list[Branch] = [tree] if isinstance(tree, Tree) else []
        while pending:
            node = pending.pop()
            if not isinstance(node, Tree):
                continue
            for child in node.children:
                if isinstance(child, Tree):
                    pending.append(child)
                elif isinstance(child, Token) and child.type == "IDENT":
                    name = str(child)
                    for candidate in (name, self._column_aliases.get(name, name)):
                        folded = _fold_case(candidate)
                        if folded.startswith("__result") and folded.endswith("__"):
                            found.add(folded)
        return found

    def _lambda_element_type(self, source: Branch) -> str | None:
        """The CEL type of an element of the list ``source`` of a Spark
        ``filter()``, for its empty typed array, or None where it cannot be
        named: a list held in JSON is read as ``ARRAY<STRING>``, a list
        column has its declared element type, a literal list the type of its
        first element, ``split()`` strings, and ``filter()`` keeps its list's
        elements. Iterative over chains of ``filter()``."""
        node = self._unwrap(source)
        while isinstance(node, Tree):
            if self._json_array_source(node) is not None:
                # from_json(L, 'ARRAY<STRING>'), where the element type is
                # declared; a dyn variable, a dyn list under a JSON column and
                # a repeated JSON column with no element_type have none, and
                # take slice(L, 1, 0).
                json_list = self._concat_json_list(node)
                if json_list is not None and json_list[2] == "dyn":
                    found = (
                        self._list_field(node)
                        if node.data in ("ident", "member_dot")
                        else None
                    )
                    # A column of JSON objects (element_type json) is read
                    # as strings too.
                    if found is None or not found.repeated or not found.element_type.strip():
                        return None
                return "string"
            if node.data == "member_dot_arg" and len(node.children) > 1:
                method = str(node.children[1])
                if method == "split":
                    return "string"
                if method == "filter":
                    node = self._unwrap(node.children[0])
                    continue
                return None
            if node.data == "list_lit":
                elements = _children(node.children[0] if node.children else None)
                token = _get_literal_token(elements[0]) if elements else None
                if token is None:
                    return None
                if _is_string_token(token):
                    return "string"
                if _is_int_token(token):
                    return "int"
                if _is_float_token(token):
                    return "double"
                if _is_bool_token(token):
                    return "bool"
                return None
            if node.data in ("ident", "member_dot"):
                found = self._list_field(node)
                if found is not None and found.repeated:
                    element = self._column_element_type(found)
                    if not found.element_type.strip() and not (found.is_json or found.is_jsonb):
                        # A repeated column's type is its element's.
                        declared = _cel_element_type(found.type or "")
                        if declared == "string":
                            return "string"
                        element = "" if declared.startswith("list<") else declared
                    return element if element and element != "dyn" else None
            return None
        return None

    def _is_lambda_comprehension_result(self, tree: Branch) -> bool:
        """Whether ``tree`` is ``map()`` or ``filter()`` written as a
        higher-order function, whose ``size()`` is the bare array size."""
        if not self._dialect.comprehensions_as_lambdas():
            return False
        node = self._unwrap_precedence(tree)
        return (
            isinstance(node, Tree)
            and node.data == "member_dot_arg"
            and len(node.children) > 1
            and str(node.children[1]) in ("map", "filter")
        )

    # ---- exists() without a subquery (Dialect.exists_as_field_predicate) ----

    def _write_exists_as_field_predicate(
        self,
        source: Branch,
        args: list[Branch],
        *,
        negated: bool,
        top: bool = False,
        value: bool = False,
    ) -> None:
        """``exists()`` as a predicate on the list itself (conformance SPEC.md,
        "OpenSearch", "Comprehensions"):

        - over a list literal, the ``OR`` of the predicate with each element
          in place of the variable, in parentheses;
        - over a list of scalars (a column or a list in JSON), one comparison
          of the element with a constant: that comparison on the list, the
          list on the left; ``NOT`` before it when ``negated``;
        - over a list of objects (a list in JSON, or a repeated field whose
          elements have fields), one comparison of a field of the element
          with a constant: that comparison on ``Dialect.write_nested_field``.

        Whether a list in JSON holds scalars or objects is read from its schema
        where it says (``element_type``, ``schema``), and otherwise from the
        predicate. Anything else raises ``UnsupportedDialectFeatureError``,
        as does an ``exists()`` over a field that is a ``value`` (SPEC.md,
        "Conditionals"): a query on a multi-valued or nested field has no
        value in the script a conditional or a comparison runs as.
        """
        if len(args) != 2:
            raise InvalidArgumentsError("exists() requires exactly 2 arguments")
        iter_var = self._get_ident_name(args[0])
        pred = args[1]
        src = self._unwrap(source)
        if isinstance(src, Tree) and src.data == "list_lit":
            if negated:
                raise _unsupported_comprehension(
                    self._dialect, "a negated exists() over a list literal"
                )
            self._write_exists_over_literal_list(src, iter_var, pred, top=top)
            return
        if value:
            raise _unsupported_comprehension(
                self._dialect, "exists() over a list held in a field, used as a value"
            )
        if negated and (
            self._is_native_list_column(source) or self._is_repeated_json_column(source)
        ):
            # A NULL list and an empty one both have no values, and the
            # must_not of NOT selects both (SPEC.md, "NULL list columns").
            raise _unsupported_comprehension(
                self._dialect, "a negated exists() over a list column"
            )
        if negated and self._json_key_list(source) is not None:
            # A missing list and an empty one both have no values, and the
            # must_not of NOT selects both (SPEC.md, "Missing keys and JSON
            # null").
            raise _unsupported_comprehension(
                self._dialect, "a negated exists() over a list read from a JSON key"
            )
        comparison = self._element_comparison(iter_var, pred)
        if comparison is None or not self._is_field_path(src):
            raise _unsupported_comprehension(
                self._dialect,
                "exists() other than one comparison of the element, or of a field of "
                "it, with a constant over a field",
            )
        op_name, keys, constant = comparison
        kind = self._list_element_kind(src)
        # A list held in JSON compared with a number is a JSON number.
        as_number = self._is_numeric_literal(constant) and (
            self._json_array_source(source) is not None
        )

        if not keys:
            if kind not in (None, "scalar"):
                raise _unsupported_comprehension(
                    self._dialect, "exists() comparing an object element as a whole"
                )

            def write_field() -> None:
                self._visit_child(source)

            if negated:
                self._w.write("NOT ")
        else:
            if kind not in (None, "object") or negated:
                raise _unsupported_comprehension(
                    self._dialect,
                    "exists() over a list of objects" if negated
                    else "exists() reading a field of a scalar element",
                )
            for key in keys:
                self._dialect.validate_field_name(key)

            def write_path() -> None:
                self._visit_child(source)
                self._w.write("." + ".".join(keys))

            def write_field() -> None:
                self._dialect.write_nested_field(
                    self._w, write_path, lambda: self._visit_child(source)
                )

        if as_number:
            self._dialect.write_json_number(self._w, write_field)
        else:
            write_field()
        self._w.write(f" {COMPARISON_OPERATORS[op_name]} ")
        self._visit_child(constant)

    def _write_exists_over_literal_list(
        self, lst: TreeT, iter_var: str, pred: Branch, *, top: bool = False
    ) -> None:
        elements = _children(lst.children[0]) if lst.children else []
        if not elements:
            raise _unsupported_comprehension(self._dialect, "exists() over an empty list")
        if self._contains_comprehension(pred):
            raise _unsupported_comprehension(
                self._dialect, "a comprehension inside another"
            )
        self._w.write("(")
        for i, element in enumerate(elements):
            if i:
                self._w.write(" OR ")
            # Operands of OR: at the top if the exists() is.
            each = _substitute_ident(pred, iter_var, element)
            if top:
                self._mark_top(each)
            self._visit_predicate(each)
        self._w.write(")")

    def _element_comparison(
        self, iter_var: str, pred: Branch
    ) -> tuple[str, list[str], Branch] | None:
        """For a predicate that is one comparison (``== < <= > >=``) of the
        element ``iter_var`` (no keys) or of a field path of it (the keys)
        with a string or number literal: the operator with the element on the
        left, the keys and the literal. None for anything else."""
        node = self._unwrap(pred)
        if not isinstance(node, Tree) or node.data != "relation" or len(node.children) != 2:
            return None
        op_node, rhs = node.children
        if not isinstance(op_node, Tree) or op_node.data not in _MIRRORED_RELATIONS:
            return None
        lhs = op_node.children[0]
        for elem, const, op in (
            (lhs, rhs, op_node.data),
            (rhs, lhs, _MIRRORED_RELATIONS[op_node.data]),
        ):
            keys = self._element_keys(elem, iter_var)
            tok = _get_literal_token(const)
            if (
                keys is not None
                and tok is not None
                and (
                    _is_string_token(tok)
                    or _is_int_token(tok)
                    or _is_uint_token(tok)
                    or _is_float_token(tok)
                )
            ):
                return op, keys, const
        return None

    def _element_keys(self, tree: Branch, iter_var: str) -> list[str] | None:
        """``[]`` for the variable ``iter_var`` itself, its field names for
        ``iter_var.a.b``, None for anything else."""
        keys: list[str] = []
        node = self._unwrap(tree)
        while isinstance(node, Tree) and node.data == "member_dot":
            keys.append(str(node.children[1]))
            node = self._unwrap(node.children[0])
        if isinstance(node, Tree) and node.data == "ident" and str(node.children[0]) == iter_var:
            keys.reverse()
            return keys
        return None

    def _is_field_path(self, node: Branch) -> bool:
        """An identifier, or a chain of field accesses on one, that is not an
        iteration variable."""
        while isinstance(node, Tree) and node.data == "member_dot":
            node = self._unwrap(node.children[0])
        return (
            isinstance(node, Tree)
            and node.data == "ident"
            and not self._is_comprehension_var(str(node.children[0]))
        )

    def _list_element_kind(self, node: Branch) -> str | None:
        """What the schema says the elements of the list ``node`` are:
        ``"object"`` (a repeated field whose ``element_type`` is json, jsonb or
        nested, or which has a ``schema``), ``"scalar"`` (any other field that
        is not JSON, a multi-valued field, or a JSON list with a scalar
        ``element_type``), ``"none"`` for a field that is no list (an object),
        or None where nothing says (a list in JSON, an undeclared name)."""
        found: FieldSchema | None = None
        if isinstance(node, Tree) and node.data == "ident":
            name = str(node.children[0])
            for schema in self._schemas.values():
                found = schema.find_field(name)
                if found is not None:
                    break
        elif isinstance(node, Tree) and node.data == "member_dot":
            found = self._object_path_field(node)
            obj = node.children[0]
            table = self._get_root_ident(obj)
            if found is None and table and self._obj_is_bare_root(obj):
                table_schema = self._schemas.get(table)
                found = table_schema.find_field(str(node.children[1])) if table_schema else None
        if found is None:
            return None
        element_type = _normalize_type(found.element_type)
        if element_type in ("json", "jsonb", "nested") or found.schema:
            return "object" if found.repeated else "none"
        if found.is_json or found.is_jsonb:
            return "scalar" if found.repeated and element_type else None
        return "scalar"

    @staticmethod
    def _contains_comprehension(tree: Branch) -> bool:
        if not isinstance(tree, Tree):
            return False
        return any(
            node.data == "member_dot_arg"
            and len(node.children) > 1
            and str(node.children[1]) in ("all", "exists", "exists_one", "map", "filter")
            for node in tree.iter_subtrees()
        )

    def _write_unnest_source(self, source: Branch, iter_var: str) -> None:
        """Write the comprehension source clause, binding iter_var. The list
        is read in the scope around the comprehension (``_outer_scope``)."""
        elements_as_json = iter_var in self._json_element_vars
        with self._outer_scope(iter_var):
            self._write_unnest_source_outer(source, iter_var, elements_as_json)

    def _write_unnest_source_outer(
        self, source: Branch, iter_var: str, elements_as_json: bool
    ) -> None:
        node = self._unwrap_precedence(source)
        if (
            self._dialect.comprehension_result_as_derived_table()
            and isinstance(node, Tree)
            and node.data == "member_dot_arg"
            and len(node.children) > 1
            and str(node.children[1]) in ("map", "filter")
        ):
            self._write_comprehension_derived_table(node, iter_var)
            return
        json_source = self._json_array_source(source)
        if json_source is not None:
            write_array, is_jsonb = json_source
            # On PostgreSQL an alias that hides a name of the scope around it
            # names the column too: AS page(page) (conformance SPEC.md, "JSON
            # lists", an iteration variable with the name of a variable).
            alias = self._dialect.json_comprehension_alias(
                iter_var, shadows_variable=self._iter_var_hides_name(iter_var)
            )
            if elements_as_json:
                self._dialect.write_json_array_comprehension_source(
                    self._w, write_array, alias, is_jsonb, elements_as_json=True
                )
            else:
                self._dialect.write_json_array_comprehension_source(
                    self._w, write_array, alias, is_jsonb
                )
            return
        # The list is a function argument (UNNEST(...), json_each(...)): a
        # conditional or a concatenation takes no parentheses of its own.
        self._dialect.write_comprehension_source(
            self._w, lambda: self._visit_child(self._unwrap(source)), iter_var
        )

    def _write_comprehension_derived_table(self, call: TreeT, iter_var: str) -> None:
        """The result of ``map()`` / ``filter()`` as the source of another
        comprehension, read as a derived table of its elements:
        ``(SELECT <element> AS value FROM <source> AS x [WHERE <filter>]) AS
        iter_var``. See ``Dialect.comprehension_result_as_derived_table``."""
        method = str(call.children[1])
        args = _children(call.children[2] if len(call.children) > 2 else None)
        if method == "filter" and len(args) != 2:
            raise InvalidArgumentsError("filter() requires exactly 2 arguments")
        if method == "map" and len(args) not in (2, 3):
            raise InvalidArgumentsError("map() requires 2 or 3 arguments")
        if self._comprehension_depth >= MAX_COMPREHENSION_DEPTH:
            raise MaxComprehensionDepthExceededError(
                "comprehension nesting depth exceeded",
                f"depth {self._comprehension_depth} exceeds limit {MAX_COMPREHENSION_DEPTH}",
            )
        inner_var = self._get_ident_name(args[0])
        predicate: Branch | None = None
        element: Branch | None = None
        if method == "filter":
            predicate = args[1]
        elif len(args) == 3:
            predicate, element = args[1], args[2]
        else:
            element = args[1]
        self._comprehension_depth += 1
        self._bind_iter_var(inner_var, call.children[0], args[1:])
        try:
            self._w.write("(SELECT ")
            if element is None:
                self._dialect.write_comprehension_element(self._w, inner_var)
            else:
                self._visit_child(element)
            self._w.write(" AS value FROM ")
            self._write_unnest_source(call.children[0], inner_var)
            if predicate is not None:
                self._w.write(" WHERE ")
                self._visit_condition(predicate)
            self._w.write(f") AS {iter_var}")
        finally:
            self._unbind_iter_var(inner_var)
            self._comprehension_depth -= 1

    def _visit_condition(self, pred: Branch, *, top: bool = True) -> None:
        """Write the condition of a comprehension's subquery, after ``WHERE``
        or as the whole of ``NOT (...)``: nothing precedes it, so it counts
        as a whole condition (SPEC.md of the conformance suite, "JSON access
        on DuckDB"). After ``WHERE`` it is at the top (``top``, see
        ``_top_nodes``); inside ``NOT (...)`` it is not."""
        self._mark_whole(pred)
        if top:
            self._mark_top(pred)
        self._visit_predicate(pred)

    def _iter_var_hides_name(self, iter_var: str) -> bool:
        """Whether the iteration variable ``iter_var`` has the name of
        something the scope around its comprehension can name, compared
        without regard to ASCII case, as PostgreSQL folds unquoted names
        (conformance SPEC.md, "JSON lists", "Names that differ only in
        case"): an enclosing iteration variable, or a variable of the
        environment. With the ``variables`` option that is any of its
        names, a JSON variable, a table or a column of any schema, whether
        the condition uses it or not; without it, only a name the
        expression itself uses (SPEC.md, "Environments", "Variable
        names"). A variable written with a column alias counts by its SQL
        name too (SPEC.md, "JSON lists", "Column names"). Read in the scope
        around the comprehension (``_outer_scope``)."""
        folded = _fold_case(iter_var)
        if any(_fold_case(name) == folded for name in self._comprehension_vars):
            return True
        if self._declared_variables is None:
            if self._free_names is None:
                free = _free_identifiers(self._root_tree, self._schemas)
                self._free_names = frozenset(
                    _fold_case(sql_name)
                    for name in free
                    for sql_name in (name, self._column_aliases.get(name, name))
                )
            return folded in self._free_names
        if self._folded_names is None:
            names: set[str] = set(self._declared_variables)
            names.update(self._json_variables)
            names.update(self._schemas)
            for schema in self._schemas.values():
                names.update(field.name for field in schema.fields)
            names.update(self._column_aliases.values())
            self._folded_names = frozenset(_fold_case(name) for name in names)
        return folded in self._folded_names

    def _environment_names(self) -> set[str]:
        """The names of the environment an iteration variable can collide
        with, as ``_iter_var_hides_name`` reads them: with the ``variables``
        option every name it declares, a JSON variable, a table or a column
        of any schema; without it, the names the expression uses. Column
        aliases count by their SQL names too."""
        names: set[str] = set()
        if self._declared_variables is None:
            if self._root_tree is not None:
                names.update(_free_identifiers(self._root_tree, self._schemas))
        else:
            names.update(self._declared_variables)
            names.update(self._json_variables)
            names.update(self._schemas)
            for schema in self._schemas.values():
                names.update(field.name for field in schema.fields)
        names.update(self._column_aliases.values())
        return names

    def _binding(self, name: str) -> _Binding:
        """The binding of ``name`` as an iteration variable, as it stands."""
        return (
            name in self._comprehension_vars,
            self._json_element_vars.get(name),
            self._iter_var_fields.get(name),
        )

    def _set_binding(self, name: str, binding: _Binding) -> None:
        bound, is_jsonb, fields = binding
        if bound:
            self._comprehension_vars.add(name)
        else:
            self._comprehension_vars.discard(name)
        if is_jsonb is None:
            self._json_element_vars.pop(name, None)
        else:
            self._json_element_vars[name] = is_jsonb
        if fields is None:
            self._iter_var_fields.pop(name, None)
        else:
            self._iter_var_fields[name] = fields

    def _is_bare_json_element(self, node: Branch) -> bool:
        """Whether ``node`` is the iteration variable of a comprehension over
        a JSON list, its element held as JSON, standing bare."""
        bare = self._unwrap_precedence(node)
        if not (isinstance(bare, Tree) and bare.data == "ident"):
            return False
        name = str(bare.children[0])
        return name in self._json_element_vars and self._is_comprehension_var(name)

    def _visit_as_text(self, node: Branch) -> None:
        """Visit ``node``; a JSON loop element standing bare is written as
        its text (``Dialect.write_json_element_text``), as an operand of a
        comparison reads it (checklist P)."""
        if self._is_bare_json_element(node):
            self._text_json_elements += 1
            try:
                self._visit_child(node)
            finally:
                self._text_json_elements -= 1
            return
        self._visit_child(node)

    @contextmanager
    def _outer_scope(self, iter_var: str) -> Iterator[None]:
        """Read with ``iter_var`` bound as it is around its comprehension:
        the comprehension's list is read in the scope around it, where a
        name the iteration variable hides is the variable it names
        (conformance SPEC.md, "JSON lists", an iteration variable with the
        name of a variable)."""
        stack = self._outer_bindings.get(iter_var)
        if not stack:
            yield
            return
        inner = self._binding(iter_var)
        self._set_binding(iter_var, stack[-1])
        try:
            yield
        finally:
            self._set_binding(iter_var, inner)

    def _bind_iter_var(self, iter_var: str, source: Branch, body: Sequence[Branch]) -> None:
        """Bind a comprehension's iteration variable over ``source``.

        Over a JSON array whose schema says its elements are objects
        (``element_type`` json or jsonb), each element is a JSON value, and a
        field of the variable is read from it as from a JSON column. So is
        each element of any other list held in JSON (a ``dyn`` list under a
        JSON column, whose type says nothing of its elements) as soon as
        ``body`` reads a field of the variable; otherwise its elements are
        taken as text.
        """
        is_jsonb = self._json_object_array_is_jsonb(source)
        if is_jsonb is None and self._reads_field_of(iter_var, body):
            json_source = self._json_array_source(source)
            if json_source is not None:
                is_jsonb = json_source[1]
        # Resolved before iter_var is bound: the source may name an outer
        # variable of the same name.
        element_fields = self._row_list_element_fields(source)
        self._outer_bindings.setdefault(iter_var, []).append(self._binding(iter_var))
        self._comprehension_vars.add(iter_var)
        if element_fields is not None:
            self._iter_var_fields[iter_var] = element_fields
        else:
            self._iter_var_fields.pop(iter_var, None)
        if is_jsonb is None:
            self._json_element_vars.pop(iter_var, None)
        else:
            self._json_element_vars[iter_var] = is_jsonb

    def _element_compared_with_dyn(self, iter_var: str, source: Branch, pred: Branch) -> bool:
        """Whether ``pred`` compares the element ``iter_var`` of a list of
        scalars with a ``dyn`` value by ``==`` or ``!=``: the form for two
        values that can be null, NULL where the value is missing, as CEL
        fails there (``_nullable_pair``). Away from the top the comprehension
        then takes the forms over a list of objects (SPEC.md, "Elements that
        lack a field"). Not on Spark, whose ``exists()`` and ``forall()`` are
        three-valued already. One pass over ``pred``."""
        if self._dialect.comprehensions_as_lambdas() or not isinstance(pred, Tree):
            return False
        pairs: list[tuple[Branch, Branch]] = []
        for node in pred.iter_subtrees():
            if node.data != "relation" or len(node.children) != 2:
                continue
            op = node.children[0]
            if not (
                isinstance(op, Tree)
                and op.data in ("relation_eq", "relation_ne")
                and op.children
            ):
                continue
            lhs, rhs = op.children[0], node.children[1]
            if iter_var in (_unwrap_ident(lhs), _unwrap_ident(rhs)):
                pairs.append((lhs, rhs))
        if not pairs:
            return False
        self._bind_iter_var(iter_var, source, [pred])
        try:
            return any(self._nullable_pair(lhs, rhs) is not None for lhs, rhs in pairs)
        finally:
            self._unbind_iter_var(iter_var)

    def _reads_field_of(self, iter_var: str, body: Sequence[Branch]) -> bool:
        """Whether ``body`` reads a field of ``iter_var``: ``iter_var.f`` or
        ``iter_var["f"]``, ``has(iter_var.f)`` included."""
        for tree in body:
            if not isinstance(tree, Tree):
                continue
            for node in tree.iter_subtrees():
                if node.data == "relation" and len(node.children) == 2:
                    # v in iter_var: membership in the element itself, a dyn
                    # value, read as JSON.
                    op = node.children[0]
                    target = self._unwrap_precedence(node.children[1])
                    if (
                        isinstance(op, Tree)
                        and op.data == "relation_in"
                        and isinstance(target, Tree)
                        and target.data == "ident"
                        and str(target.children[0]) == iter_var
                    ):
                        return True
                    continue
                if node.data == "member_index":
                    key = _get_literal_token(node.children[1])
                    if key is None or not _is_string_token(key):
                        continue
                elif node.data != "member_dot":
                    continue
                obj = node.children[0]
                if self._obj_is_bare_root(obj) and self._get_root_ident(obj) == iter_var:
                    return True
        return False

    def _unbind_iter_var(self, iter_var: str) -> None:
        stack = self._outer_bindings.get(iter_var)
        if stack:
            self._set_binding(iter_var, stack.pop())
            return
        self._comprehension_vars.discard(iter_var)
        self._json_element_vars.pop(iter_var, None)
        self._iter_var_fields.pop(iter_var, None)

    def _json_object_array_is_jsonb(self, source: Branch) -> bool | None:
        """For ``table.col``, a repeated JSON column whose elements are
        objects, whether the column is jsonb; None for any other source."""
        node = self._unwrap_precedence(source)
        if not isinstance(node, Tree) or node.data != "member_dot":
            return None
        table = self._get_root_ident(node.children[0])
        if not table or not self._obj_is_bare_root(node.children[0]):
            return None
        if self._is_comprehension_var(table) or self._is_json_variable_root(table):
            return None
        schema = self._schemas.get(table)
        field = schema.find_field(str(node.children[1])) if schema else None
        if (
            field is None
            or not field.is_json
            or not field.repeated
            or field.element_type.lower() not in ("json", "jsonb")
        ):
            return None
        return field.is_jsonb

    def _json_root_is_jsonb(self, name: str | None) -> bool:
        """Whether the root of a JSON path, a JSON variable or an iteration
        variable over JSON objects, is jsonb on PostgreSQL. JSON variables
        are."""
        if name is None:
            return True
        return self._json_element_vars.get(name, True)

    def _visit_comp_all(
        self, source: Branch, args: list[Branch], *, top: bool, under_not: bool
    ) -> None:
        """all(x, pred) -> NOT EXISTS (SELECT 1 FROM UNNEST(src) AS x WHERE NOT (pred));
        see ``_write_exists_or_all``."""
        if len(args) != 2:
            raise InvalidArgumentsError("all() requires exactly 2 arguments")
        self._write_exists_or_all(source, args, is_all=True, top=top, under_not=under_not)

    def _visit_comp_exists(
        self,
        source: Branch,
        args: list[Branch],
        *,
        top: bool,
        under_not: bool,
        top_not_operand: bool,
    ) -> None:
        """exists(x, pred) -> EXISTS (SELECT 1 FROM UNNEST(src) AS x WHERE pred);
        see ``_write_exists_or_all``."""
        if len(args) != 2:
            raise InvalidArgumentsError("exists() requires exactly 2 arguments")
        self._write_exists_or_all(
            source,
            args,
            is_all=False,
            top=top,
            under_not=under_not,
            top_not_operand=top_not_operand,
        )

    def _write_exists_or_all(
        self,
        source: Branch,
        args: list[Branch],
        *,
        is_all: bool,
        top: bool,
        under_not: bool,
        top_not_operand: bool = False,
    ) -> None:
        """``exists()`` or ``all()`` (SPEC.md, "Missing keys and JSON null").

        At the top, ``exists()`` is ``EXISTS (... WHERE pred)``; ``all()`` is
        ``NOT EXISTS (... WHERE NOT (pred))``, each the dialect's form. Over a
        list of objects whose predicate reads a field of the element, which
        is NULL where the element lacks the field, ``exists()`` away from the
        top is ``TRUE IN (SELECT pred FROM ...)`` and ``all()`` always
        ``FALSE NOT IN (SELECT pred FROM ...)``: SQL's ``IN`` is NULL where
        no element decides and one is NULL, as CEL fails there. Over a list
        read from a JSON key, NULL where the key is missing, ``all()`` and
        ``exists()`` away from the top are guarded: ``CASE WHEN <list> IS NOT
        NULL THEN ... END``. The operand of ``NOT`` is then parenthesized.

        Where ``Dialect.any_of_subquery_needs_truth_test`` (MySQL), the ``IN``
        form is written ``(<form>) = TRUE`` except in three places: ``FALSE
        NOT IN`` at the ``top``, ``TRUE IN`` as the operand of a ``NOT`` at
        the top (``top_not_operand``), and either inside the list guard.
        """
        iter_var = self._get_ident_name(args[0])
        pred = args[1]
        objects = (
            self._reads_field_of(iter_var, [pred]) and self._json_array_source(source) is not None
        )
        any_of = (is_all or not top) and (
            objects or self._element_compared_with_dyn(iter_var, source, pred)
        )
        key_list = self._comprehension_list_guard(source) if (is_all or not top) else None
        parens = under_not and (any_of or key_list is not None)
        if parens:
            self._w.write("(")
        if key_list is not None:
            self._w.write("CASE WHEN ")
            key_list()
            self._w.write(" THEN ")
        self._bind_iter_var(iter_var, source, args[1:])
        try:
            if any_of:
                # Bare only at the top (all()), under a NOT at the top
                # (exists()), and inside the guard.
                plain = key_list is not None or (top if is_all else top_not_operand)
                truth_test = not plain and self._dialect.any_of_subquery_needs_truth_test()
                if truth_test:
                    self._w.write("(")
                self._w.write("FALSE NOT IN (SELECT " if is_all else "TRUE IN (SELECT ")
                self._visit_predicate(pred)
                self._w.write(" FROM ")
                self._write_unnest_source(source, iter_var)
                self._w.write(")")
                if truth_test:
                    self._w.write(") = TRUE")
            elif is_all:
                def _all_body() -> None:
                    self._write_unnest_source(source, iter_var)
                    self._w.write(" WHERE NOT (")
                    self._visit_condition(pred, top=False)
                    self._w.write(")")

                self._dialect.write_comprehension_not_exists(self._w, _all_body)
            else:
                def _exists_body() -> None:
                    self._write_unnest_source(source, iter_var)
                    self._w.write(" WHERE ")
                    self._visit_condition(pred)

                self._dialect.write_comprehension_exists(self._w, _exists_body)
        finally:
            self._unbind_iter_var(iter_var)
        if key_list is not None:
            self._w.write(" END")
        if parens:
            self._w.write(")")

    def _visit_comp_exists_one(
        self,
        source: Branch,
        args: list[Branch],
        *,
        top: bool = False,
        under_not: bool = False,
        operand: bool = False,
    ) -> None:
        """exists_one(x, pred) -> (SELECT COUNT(*) FROM UNNEST(src) AS x WHERE pred) = 1.

        Over a list of objects whose predicate reads a field of the element,
        wherever it is: ``(SELECT CASE WHEN COUNT(*) = COUNT(p) THEN
        COUNT(CASE WHEN p THEN 1 END) = 1 END FROM ...)``, NULL unless ``p``
        is not NULL on every element, as CEL fails if it fails on any; ``p``
        is written (and its parameters bound) twice. Away from the ``top`` a
        list that may be NULL is guarded as ``exists()`` is, ``map()`` and
        ``filter()`` of one by ``T(r)`` of the list they read
        (``_comprehension_list_guard``; SPEC.md, "Missing keys and JSON
        null", "NULL list columns")."""
        if len(args) != 2:
            raise InvalidArgumentsError("exists_one() requires exactly 2 arguments")
        iter_var = self._get_ident_name(args[0])
        pred = args[1]
        objects = (
            self._reads_field_of(iter_var, [pred]) and self._json_array_source(source) is not None
        ) or self._element_compared_with_dyn(iter_var, source, pred)
        guard = None if top else self._comprehension_list_guard(source)
        # ``(SELECT COUNT(*) ...) = 1`` is parenthesized as the operand of a
        # comparison: ``active = (... = 1)``, not ``active = ... = 1``. The
        # guard's CASE ... END is one term already.
        parens = (under_not and guard is not None) or (
            operand and guard is None and not objects
        )
        if parens:
            self._w.write("(")
        if guard is not None:
            self._w.write("CASE WHEN ")
            guard()
            self._w.write(" THEN ")
        self._bind_iter_var(iter_var, source, args[1:])
        try:
            if objects:
                self._w.write("(SELECT CASE WHEN COUNT(*) = COUNT(")
                self._visit_predicate(pred)
                self._w.write(") THEN COUNT(CASE WHEN ")
                self._visit_predicate(pred)
                self._w.write(" THEN 1 END) = 1 END FROM ")
                self._write_unnest_source(source, iter_var)
                self._w.write(")")
            else:
                self._w.write("(SELECT COUNT(*) FROM ")
                self._write_unnest_source(source, iter_var)
                self._w.write(" WHERE ")
                self._visit_condition(pred)
                self._w.write(") = 1")
        finally:
            self._unbind_iter_var(iter_var)
        if guard is not None:
            self._w.write(" END")
        if parens:
            self._w.write(")")

    def _visit_comp_map(self, source: Branch, args: list[Branch]) -> None:
        """map(x, transform) -> ARRAY(SELECT transform FROM UNNEST(src) AS x)"""
        if len(args) != 2:
            raise InvalidArgumentsError("map() requires exactly 2 arguments")
        iter_var = self._get_ident_name(args[0])
        transform = args[1]
        if not self._dialect.supports_lists_of_lists() and self._is_array_expression(transform):
            raise _no_lists_of_lists(self._dialect)
        self._bind_iter_var(iter_var, source, args[1:])
        try:
            self._dialect.write_array_subquery_open(self._w)
            self._visit_child(transform)
            self._dialect.write_array_subquery_expr_close(self._w)
            self._w.write(" FROM ")
            self._write_unnest_source(source, iter_var)
            self._w.write(")")
        finally:
            self._unbind_iter_var(iter_var)

    def _visit_comp_map_filter(self, source: Branch, args: list[Branch]) -> None:
        """map(x, filter, transform) -> ARRAY(SELECT transform FROM UNNEST(src) AS x WHERE filter)"""
        iter_var = self._get_ident_name(args[0])
        filter_pred = args[1]
        transform = args[2]
        self._bind_iter_var(iter_var, source, args[1:])
        try:
            self._dialect.write_array_subquery_open(self._w)
            self._visit_child(transform)
            self._dialect.write_array_subquery_expr_close(self._w)
            self._w.write(" FROM ")
            self._write_unnest_source(source, iter_var)
            self._w.write(" WHERE ")
            self._visit_condition(filter_pred)
            self._w.write(")")
        finally:
            self._unbind_iter_var(iter_var)

    def _visit_comp_filter(self, source: Branch, args: list[Branch]) -> None:
        """filter(x, pred) -> ARRAY(SELECT x FROM UNNEST(src) AS x WHERE pred)"""
        if len(args) != 2:
            raise InvalidArgumentsError("filter() requires exactly 2 arguments")
        iter_var = self._get_ident_name(args[0])
        pred = args[1]
        self._bind_iter_var(iter_var, source, args[1:])
        try:
            self._dialect.write_array_subquery_open(self._w)
            self._dialect.write_comprehension_element(self._w, iter_var)
            self._dialect.write_array_subquery_expr_close(self._w)
            self._w.write(" FROM ")
            self._write_unnest_source(source, iter_var)
            self._w.write(" WHERE ")
            self._visit_condition(pred)
            self._w.write(")")
        finally:
            self._unbind_iter_var(iter_var)

    # ---- JSON support ----

    def _is_json_variable_root(self, name: str | None) -> bool:
        """Return True if name is a CEL variable declared as flat JSONB.

        Comprehension iter vars shadow json_variables — a json_variable that
        collides with a comprehension variable is treated as a non-JSON ident
        inside the comprehension body.
        """
        if not name:
            return False
        if self._is_comprehension_var(name):
            # An iteration variable over a JSON array of objects is read as
            # a JSON column; any other shadows a JSON variable of its name.
            return name in self._json_element_vars
        return name in self._json_variables

    def _is_field_json(self, table_name: str, field_name: str) -> bool:
        return field_is_json(self._schemas, table_name, field_name)

    def _is_field_jsonb(self, table_name: str, field_name: str) -> bool:
        schema = self._schemas.get(table_name)
        if not schema:
            return False
        field = schema.find_field(field_name)
        return field is not None and field.is_jsonb

    def _is_nested_json_field(self, tree: TreeT) -> bool:
        """Check if a member_dot chain involves a JSON field."""
        if tree.data != "member_dot":
            return False
        obj = tree.children[0]
        table_name = self._get_root_ident(obj)
        if not table_name:
            return False
        first_field = self._get_first_field(obj, str(tree.children[1]))
        return self._is_field_json(table_name, first_field)

    def _build_json_path(self, tree: TreeT) -> None:
        """Build a JSON path expression from a member_dot / member_index chain.

        A value of a JSON variable whose values are numbers is written as a
        number (``write_json_number``), wherever it appears.
        """
        root_node, parts = self._collect_json_chain(tree)
        root = self._get_root_ident(root_node)
        root_is_json_column = self._is_json_variable_root(root)
        if root_is_json_column and root is not None and self._is_json_number(root, parts):
            value_type = self._json_value_type(root, parts)
            if value_type == "uint":
                # A JSON uint is cast to an exact type wherever it is (SPEC.md,
                # "JSON uints"): it may exceed 2^63 - 1.
                self._dialect.write_json_uint(
                    self._w,
                    lambda: self._emit_json_path(root_node, parts, root_is_column=True),
                )
                return
            if self._json_int_cast and value_type in ("int", "uint"):
                self._dialect.write_json_int(
                    self._w,
                    lambda: self._emit_json_path(root_node, parts, root_is_column=True),
                    value_type,
                )
                return
            self._dialect.write_json_number(
                self._w,
                lambda: self._emit_json_path(root_node, parts, root_is_column=True),
            )
            return
        self._emit_json_path(root_node, parts, root_is_column=root_is_json_column)

    def _json_value_type(self, root: str, parts: list[str]) -> str | None:
        """The declared CEL type of ``root.<parts>``, where ``root`` is a JSON
        variable and the path is one key: the type of the variable's values.
        Below a ``dyn`` variable every key is ``dyn``, at any depth."""
        value_type = self._json_value_types.get(root)
        if len(parts) != 1 and value_type != "dyn":
            return None
        return value_type

    def _json_list_element_type(self, tree: Branch) -> str | None:
        """For ``v.k[i]`` (``tree``, parentheses ignored), ``i`` an int
        literal and ``v`` a JSON variable whose values are lists
        (``map<string,list<int>>``), the declared type of the elements:
        ``int``, ``string`` and so on. Otherwise None."""
        node = self._unwrap_precedence(tree)
        if not (
            isinstance(node, Tree)
            and node.data == "member_index"
            and self._is_json_list_index(node)
        ):
            return None
        obj = self._unwrap_precedence(node.children[0])
        if not isinstance(obj, Tree):
            return None
        root_node, parts = self._collect_json_chain(obj)
        root = self._get_root_ident(root_node)
        if root is None or not self._is_json_variable_root(root):
            return None
        value_type = self._json_value_type(root, parts)
        if value_type is None or not (value_type.startswith("list<") and value_type.endswith(">")):
            return None
        return value_type[len("list<"):-1].strip()

    def _is_json_list_index(self, tree: Branch) -> bool:
        """True if ``tree`` is ``l[i]``, ``i`` an int literal, of a list held
        in JSON: the index is a step of the JSON path (``member_index``)."""
        node = self._unwrap_precedence(tree)
        if not (isinstance(node, Tree) and node.data == "member_index"):
            return False
        return id(node) in self._json_list_steps and (
            self._json_access_steps(node.children[0]) > 0
            or self._is_json_index_chain(node.children[0])
        )

    def _is_json_index_chain(self, tree: Branch) -> bool:
        """Whether ``tree`` (parentheses ignored) is ``l[i]``, ``i`` an int
        literal, of a list held in JSON whose index is read as a step of the
        JSON path, as the last step or before another index: ``l`` a JSON
        list column (``_json_list_column``), a JSON access, or another such
        index (``tree.grid[0][1]``). Iterative."""
        node = self._unwrap_precedence(tree)
        while (
            isinstance(node, Tree)
            and node.data == "member_index"
            and id(node) in self._json_list_steps
        ):
            obj = node.children[0]
            if self._json_list_column(obj) is not None or self._json_access_steps(obj) > 0:
                return True
            node = self._unwrap_precedence(obj)
        return False

    def _json_chain_is_jsonb(self, root_node: TreeT | Token, parts: list[str]) -> bool:
        """Whether the JSON value a (root, parts) chain reads from is jsonb
        on PostgreSQL: a JSON variable or element, or the JSON column
        ``parts[0]`` of a table."""
        root = self._get_root_ident(root_node)
        if self._is_json_variable_root(root) or root is None or not parts:
            return self._json_root_is_jsonb(root)
        return self._is_field_jsonb(root, parts[0])

    def _json_element_number_type(self, tree: Branch) -> str | None:
        """The type of a JSON list element written as a number (``int``,
        ``uint`` or ``double``), else None."""
        element_type = self._json_list_element_type(tree)
        return element_type if element_type in ("int", "uint", "double") else None

    def _is_json_number_access(self, tree: Branch) -> bool:
        """True if ``tree`` is written by ``write_json_number``."""
        if self._json_element_number_type(tree) is not None:
            return True
        node = self._unwrap_precedence(tree)
        if not isinstance(node, Tree) or node.data not in ("member_dot", "member_index"):
            return False
        root_node, parts = self._collect_json_chain(node)
        root = self._get_root_ident(root_node)
        return (
            root is not None
            and self._is_json_variable_root(root)
            and self._is_json_number(root, parts)
        )

    def _is_json_number(self, root: str, parts: list[str]) -> bool:
        return self._json_value_type(root, parts) in ("int", "uint", "double")

    def _is_json_text_access(self, tree: Branch) -> bool:
        """True if ``tree`` is a JSON value of CEL type ``dyn`` read as text:
        a field of a JSON column, or of the iteration variable of a
        comprehension over a JSON list of objects. Not a value of a JSON
        variable: that is a number only where its declared value type says so
        (``_is_json_number_access``), except a ``dyn`` one, whose keys are
        ``dyn`` at any depth, as a JSON column's are (SPEC.md, "Missing keys
        and JSON null", a key of a ``dyn`` variable)."""
        if self._is_untyped_json_element(tree):
            return True
        if self._json_access_steps(tree) == 0:
            return False
        node = self._unwrap_precedence(tree)
        assert isinstance(node, Tree)
        root = self._get_root_ident(self._collect_json_chain(node)[0])
        return not (
            root is not None
            and not self._is_comprehension_var(root)
            and self._is_json_variable_root(root)
            and self._json_value_types.get(root) != "dyn"
        )

    def _write_as_json_number(self, tree: Branch) -> None:
        """Write the JSON value read as text ``tree`` as a number
        (``write_json_number``): ``(i->>'qty')::numeric``."""
        self._dialect.write_json_number(self._w, lambda: self._visit_as_text(tree))

    def _says_number(self, tree: Branch) -> bool:
        """True if ``tree`` is a number to CEL whatever its operands: a
        numeric literal, a JSON number, a product, quotient, remainder or
        negation (CEL defines those only for numbers), or a sum or
        difference with an operand that is one. A JSON value compared with
        it, or added to it, is a JSON number (SPEC.md, "JSON numbers")."""
        node = self._unwrap(tree)
        if self._is_numeric_literal(node) or self._is_json_number_access(node):
            return True
        if not isinstance(node, Tree) or len(node.children) != 2:
            return False
        if node.data in ("multiplication", "unary"):
            op = node.children[0]
            return isinstance(op, Tree) and op.data in (
                "multiplication_mul", "multiplication_div", "multiplication_mod", "unary_neg",
            )
        if node.data == "addition":
            op = node.children[0]
            if not isinstance(op, Tree) or op.data not in ("addition_add", "addition_sub"):
                return False
            return self._says_number(op.children[0]) or self._says_number(node.children[1])
        return False

    def _json_array_source(
        self, tree: Branch, *, require_list: bool = False
    ) -> tuple[Callable[[bool], None], bool] | None:
        """A list held in JSON: ``doc.labels`` on a JSON variable, or a JSON
        column ``table.col`` or a path inside one.

        Returns a function that writes the array (as JSON when given True,
        as text otherwise) and whether a PostgreSQL column is jsonb, or None
        if ``tree`` is not such a list. With ``require_list``, only a value
        that is a list qualifies: a JSON variable whose values are lists or
        ``dyn``, a JSON column declared ``repeated``, or a ``dyn`` value below
        a JSON column, which is taken to be a list (conformance SPEC.md, "JSON
        lists", ``size()``).
        """
        node = self._unwrap_precedence(tree)
        if self._is_dyn_json_variable(node):
            # A dyn variable holding a list is read as a list under a key is,
            # with the column in place of the path (conformance SPEC.md,
            # "JSON lists", a JSON list that is a variable).
            assert isinstance(node, Tree)
            variable = node

            def write_variable(as_json: bool) -> None:
                self._visit_child(variable)

            return write_variable, self._json_root_is_jsonb(str(node.children[0]))
        if not isinstance(node, Tree) or node.data not in ("member_dot", "member_index"):
            return None
        # An element read at a list index, whose type is dyn unless a JSON
        # variable's declared type says (key_chains/index_size).
        element = False
        if node.data == "member_index":
            key = _get_literal_token(node.children[1])
            if key is None or not _is_string_token(key):
                if not self._is_json_index_chain(node):
                    return None
                element_type = self._json_list_element_type(node)
                if require_list and element_type is not None and not element_type.startswith("list"):
                    return None
                element = True
        root_node, parts = self._collect_json_chain(node)
        root = self._get_root_ident(root_node)
        if not root or not parts:
            return None
        if element:
            root_is_column = self._is_json_variable_root(root)
            is_jsonb = self._json_chain_is_jsonb(root_node, parts)
        elif self._is_json_variable_root(root):
            # Below an element of a JSON list of objects every key is dyn
            # ("Chains on loop elements").
            value_type = (
                "dyn"
                if self._is_comprehension_var(root)
                else self._json_value_type(root, parts) or ""
            )
            if require_list and not (value_type.startswith("list") or value_type == "dyn"):
                return None
            root_is_column, is_jsonb = True, self._json_root_is_jsonb(root)
        elif not self._is_comprehension_var(root) and self._is_field_json(root, parts[0]):
            # Below the column the value is dyn, taken to be a list.
            if require_list and len(parts) == 1 and not self._is_field_array(root, parts[0]):
                return None
            self._validate_field_in_schema(root, parts[0])
            root_is_column, is_jsonb = False, self._is_field_jsonb(root, parts[0])
        else:
            return None

        def write_array(as_json: bool) -> None:
            self._depth += 1
            try:
                self._check_limits()
                self._emit_json_path(
                    root_node, parts, root_is_column=root_is_column, as_json=as_json
                )
            finally:
                self._depth -= 1

        return write_array, is_jsonb

    def _json_list_column(self, tree: Branch) -> str | None:
        """For a list that is a JSON column itself, the CEL type of its
        elements: ``dyn`` for a ``dyn`` JSON variable (``labels``) or a
        repeated JSON column with no ``element_type`` (``product.keywords``),
        ``string`` for one of text. None for anything else, a column of
        objects too."""
        if self._is_dyn_json_variable(tree):
            return "dyn"
        if not self._is_repeated_json_column(tree):
            return None
        node = self._unwrap(tree)
        assert isinstance(node, Tree)
        found = self._list_field(node)
        if found is None:
            return None
        element = self._column_element_type(found)
        return element if element in ("dyn", "string") and not found.schema else None

    def _is_untyped_json_element(self, tree: Branch) -> bool:
        """Whether ``tree`` is ``l[i]``, ``i`` an int literal, of a JSON list
        whose type says nothing of its elements (``_json_list_column`` gives
        ``dyn``): it is taken as the value it is compared with says."""
        node = self._unwrap_precedence(tree)
        if not (isinstance(node, Tree) and node.data == "member_index"):
            return False
        if not self._is_list_step_node(node):
            return False
        column = self._json_list_column(node.children[0])
        if column is not None:
            return column == "dyn"
        # An element of a list below a JSON key is dyn unless the declared
        # type of a JSON variable's values says what its elements are.
        return self._is_json_index_chain(node) and self._json_list_element_type(node) is None

    def _keeps_dyn_json_elements(self, tree: Branch) -> bool:
        """Whether ``tree`` is ``filter()``, or ``map(x, x)``, of a JSON list
        whose elements have no declared type (``_json_list_column`` gives
        ``dyn``), at any depth of such a chain: its elements are the JSON
        list's, read as text (``json/json_dyn_variable_filter_index_concat_column``).
        Iterative."""
        node = self._unwrap(tree)
        while (
            isinstance(node, Tree)
            and node.data == "member_dot_arg"
            and len(node.children) > 2
        ):
            method = str(node.children[1])
            args = _children(node.children[2])
            if method == "map" and len(args) == 2:
                body = self._unwrap(args[1])
                if not (
                    isinstance(body, Tree)
                    and body.data == "ident"
                    and str(body.children[0]) == self._get_ident_name(args[0])
                ):
                    return False
            elif method != "filter" or len(args) != 2:
                return False
            node = self._unwrap(node.children[0])
            if self._json_list_column(node) == "dyn":
                return True
        return False

    def _is_dyn_json_variable(self, tree: Branch) -> bool:
        """Whether ``tree`` (parentheses ignored) is a bare JSON variable of
        type ``dyn``, one JSON column of any value (``json_variables``
        ``{"labels": "dyn"}``), not hidden by an iteration variable."""
        node = self._unwrap(tree)
        if not (isinstance(node, Tree) and node.data == "ident"):
            return False
        name = str(node.children[0])
        return (
            not self._is_comprehension_var(name)
            and name in self._json_variables
            and self._json_value_types.get(name) == "dyn"
        )

    def _json_key_list(self, tree: Branch) -> tuple[Callable[[], None], int] | None:
        """A list read from a JSON key (``doc.labels``, ``product.metadata.labels``,
        a field of a JSON element), which is NULL where the key is missing; not
        a JSON column itself (``product.tags``). Returns a function that writes
        the list as JSON and the number of keys read, or None."""
        source = self._json_array_source(tree)
        if source is None:
            return None
        node = self._unwrap_precedence(tree)
        assert isinstance(node, Tree)
        if self._is_dyn_json_variable(node):
            # The JSON column itself, NULL where it holds no list.
            write_variable = source[0]
            return (lambda: write_variable(True)), 0
        root_node, parts = self._collect_json_chain(node)
        root = self._get_root_ident(root_node)
        steps = len(parts) if self._is_json_variable_root(root) else len(parts) - 1
        if steps < 1:
            return None
        write_array = source[0]
        return (lambda: write_array(True)), steps

    def _write_json_key_list_guard(self, key_list: tuple[Callable[[], None], int]) -> None:
        """``<list> IS NOT NULL`` for a list from ``_json_key_list``. On DuckDB
        ``IS NOT NULL`` binds more tightly than ``->``, so a single step is
        parenthesized (a chain already is)."""
        write_list, steps = key_list
        parens = steps == 1 and self._dialect.json_comparison_operand_needs_parentheses()
        if parens:
            self._w.write("(")
        write_list()
        if parens:
            self._w.write(")")
        self._w.write(" IS NOT NULL")

    def _json_value_path(self, tree: Branch) -> tuple[Callable[[], None], list[str], bool]:
        """For a JSON value of CEL type ``dyn`` (``_is_json_text_access``): a
        function that writes the JSON value the keys are read from (the column,
        or the iteration variable), the keys, and whether it is jsonb on
        PostgreSQL."""
        node = self._unwrap_precedence(tree)
        assert isinstance(node, Tree)
        root_node, parts = self._collect_json_chain(node)
        root = self._get_root_ident(root_node)
        if self._is_json_variable_root(root):
            write_base, keys = self._json_path_base(root_node, parts, root_is_column=True)
            return write_base, keys, self._json_root_is_jsonb(root)
        assert root is not None
        write_base, keys = self._json_path_base(root_node, parts, root_is_column=False)
        return write_base, keys, self._is_field_jsonb(root, parts[0])

    def _json_path_base(
        self, root_node: TreeT | Token, parts: list[str], *, root_is_column: bool
    ) -> tuple[Callable[[], None], list[str]]:
        """Split a (root, parts) chain into a function that writes the JSON
        value and the JSON keys read from it (see ``_emit_json_path``)."""

        def visit_root() -> None:
            if isinstance(root_node, Tree):
                self._visit_child(root_node)
            else:
                self._w.write(str(root_node))

        if root_is_column:
            return visit_root, parts
        json_col = parts[0]
        # The JSON column is a column name, checked as one (reserved words,
        # length); only the keys of the path below it are JSON keys.
        self._dialect.validate_column_name(json_col)

        def write_base() -> None:
            visit_root()
            self._w.write(f".{json_col}")

        return write_base, parts[1:]

    def _collect_json_chain(self, tree: TreeT) -> tuple[TreeT | Token, list[str]]:
        """Split ``root.a["b"].c`` into its root and the keys ``[a, b, c]``.

        Both a field (``member_dot``) and an index by a string literal
        (``member_index``) are one key, so a mixed or bracketed chain is one
        path, as a dotted one is.
        """
        parts: list[str] = []
        node: TreeT | Token = tree
        while isinstance(node, Tree):
            if node.data == "member_dot":
                parts.append(str(node.children[1]))
            elif node.data == "member_index":
                key = _get_literal_token(node.children[1])
                if id(node) in self._json_list_steps:
                    # A list index into a JSON value is a step of the one
                    # path, with keys after it ("A chain after a list index")
                    # or as the last step ("An index reads only a list"),
                    # literal or computed ("Computed list indexes").
                    parts.append(self._json_list_step_of(node))
                    node = node.children[0]
                    inner = _paren_chain_operand(node)
                    if inner is not None:
                        node = inner
                    while (
                        isinstance(node, Tree)
                        and node.data in ("member", "primary")
                        and len(node.children) == 1
                    ):
                        node = node.children[0]
                    continue
                if key is None or not _is_string_token(key):
                    break
                raw_key = _strip_quotes(str(key))
                self._dialect.validate_json_key(raw_key)
                parts.append(raw_key)
            else:
                break
            node = node.children[0]
            # Parentheses around the operand are no step (_paren_chain_operand).
            inner = _paren_chain_operand(node)
            if inner is not None:
                node = inner
            # Unwrap single-child wrappers
            while isinstance(node, Tree) and node.data in ("member", "primary") and len(node.children) == 1:
                node = node.children[0]
        parts.reverse()
        return node, parts

    def _computed_index_kind(self, index: Branch, index_is_json: bool) -> str | None:
        """The kind of a computed index into a JSON value, for
        ``_fold_json_key_indexes``: ``"int"`` for an index whose CEL type is
        int, ``"json"`` for one read from JSON whose type is ``dyn`` or a
        number, None for anything else (a string is a key of a map). A JSON
        value is read as one, whatever a table of the same name declares."""
        if not index_is_json:
            return "int" if self._is_int_expression(index) else None
        # Parentheses dropped: tree.rows[(tree.n)] is tree.rows[tree.n].
        node = self._unwrap(index)
        if not isinstance(node, Tree) or node.data not in ("member_dot", "member_index"):
            return None
        root_node, parts = self._collect_json_chain(node)
        root = self._get_root_ident(root_node)
        if (
            root is not None
            and parts
            and self._is_json_variable_root(root)
            and not self._is_comprehension_var(root)
        ):
            value_type = self._json_value_type(root, parts)
            if value_type not in (None, "dyn", "double", "int", "uint"):
                return None
        return "json"

    def _json_list_step_of(self, node: TreeT) -> JsonListStep:
        """The step of the list index ``node`` of ``_json_list_steps``: a
        literal index, one that reads nothing, or a computed one whose ``K``
        is written where the dialect places it (conformance SPEC.md, "An
        index into a JSON list")."""
        index = node.children[1]
        kind = self._computed_list_steps.get(id(node))
        if kind is None:
            value = _numeric_index_literal(index)
            assert value is not None
            return _literal_list_step(value)

        def write_index() -> None:
            self._depth += 1
            try:
                self._check_limits()
                # An int read from a JSON variable is cast to the integer
                # type in the arithmetic (m.n + 1): BigQuery's SAFE_OFFSET
                # takes no FLOAT64.
                self._write_with_json_int_cast(index)
            finally:
                self._depth -= 1

        if kind == "int":
            return json_computed_step(
                lambda: self._dialect.write_int_list_index(self._w, write_index)
            )
        return json_computed_step(lambda: self._write_json_number_index(index))

    def _write_json_number_index(self, index: Branch) -> None:
        """``K`` of an index read from JSON (``Dialect.
        write_json_number_list_index``)."""
        self._depth += 1
        try:
            self._check_limits()
            node = self._unwrap(index)
            assert isinstance(node, Tree)
            root_node, parts = self._collect_json_chain(node)
            root_is_column = self._is_json_variable_root(self._get_root_ident(root_node))
            write_base, keys = self._json_path_base(
                root_node, parts, root_is_column=root_is_column
            )
            if not keys:
                # A JSON column itself (t.n): its value has no number read
                # of the forms of a key.
                raise UnsupportedDialectFeatureError(
                    "a list index that is a JSON column itself is not supported",
                    "an index read from JSON is read from a key of a JSON value",
                )
            if json_path_reads_nothing(keys):
                # A read through an index that reads nothing: NULL, as CEL
                # fails there.
                self._dialect.check_json_list_index()
                self._w.write("NULL")
                return

            def write_text() -> None:
                self._emit_json_path(root_node, parts, root_is_column=root_is_column)

            self._dialect.write_json_number_list_index(
                self._w,
                write_base,
                keys,
                self._json_chain_is_jsonb(root_node, parts),
                write_text,
            )
        finally:
            self._depth -= 1

    def _emit_json_path(
        self,
        root_node: TreeT | Token,
        parts: list[str],
        *,
        root_is_column: bool,
        as_json: bool = False,
    ) -> None:
        """Emit a JSON path expression for a (root, parts) chain.

        When root_is_column is True, the root ident IS the JSON column and
        every entry in parts is a JSON key. Otherwise the first entry of parts
        is the JSON column on the table and the remainder are JSON keys.

        The last value is text, unless ``as_json``, where it stays JSON.
        """
        if not parts:
            self._visit_json_root(root_node)
            return
        # With root_is_column the root ident is the JSON column and every part
        # a JSON key; otherwise the first part is the JSON column on the table.
        write_base, key_parts = self._json_path_base(
            root_node, parts, root_is_column=root_is_column
        )
        if not key_parts:
            # Simple table.json_col field access — emit as plain ident.
            write_base()
            return
        if json_path_reads_nothing(key_parts):
            # Through an index that reads nothing (conformance SPEC.md,
            # "List indexes that read nothing").
            self._dialect.check_json_list_index()
            self._w.write("NULL")
            return

        self._dialect.write_json_value(
            self._w,
            write_base,
            key_parts,
            as_json=as_json,
            is_jsonb=self._json_chain_is_jsonb(root_node, parts),
        )

    def _visit_json_root(self, root_node: TreeT | Token) -> None:
        """Write the root of a JSON chain from ``_collect_json_chain``."""
        if isinstance(root_node, Tree):
            self._visit_child(root_node)
        else:
            self._w.write(str(root_node))

    # ---- Schema helpers ----

    def _validate_field_in_schema(self, table_name: str, field_name: str) -> None:
        """Validate that a field exists in the schema for a table.

        No-op if validate_schema is False.
        """
        if not self._validate_schema:
            return
        schema = self._schemas.get(table_name)
        if schema is None:
            raise InvalidSchemaError(
                ERR_MSG_SCHEMA_VALIDATION_FAILED,
                f"table '{table_name}' not found in schemas",
            )
        if schema.find_field(field_name) is None:
            raise InvalidSchemaError(
                ERR_MSG_SCHEMA_VALIDATION_FAILED,
                f"field '{field_name}' not found in schema for '{table_name}'",
            )

    def _is_native_list_column(self, tree: Branch) -> bool:
        """Whether ``tree`` is a column of a native list type (SPEC.md, "NULL
        list columns"): an identifier or ``table.field`` that a schema declares
        repeated and not JSON. A repeated JSON column (``product.tags``) is
        not one."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree):
            return False
        found: FieldSchema | None = None
        if node.data == "ident":
            name = str(node.children[0])
            if self._is_comprehension_var(name) or name in self._json_variables:
                return False
            for schema in self._schemas.values():
                found = schema.find_field(name)
                if found is not None:
                    break
        elif node.data == "member_dot":
            found = self._object_path_field(node)
        return (
            found is not None and found.repeated and not (found.is_json or found.is_jsonb)
        )

    def _comprehension_list_guard(self, source: Branch) -> Callable[[], None] | None:
        """The guard of ``all()`` or ``exists()`` over ``source``: the NULL
        test of a list that may be NULL (``_null_list_guard``), and for
        ``map()`` or ``filter()`` of a list ``r`` the test ``T(r)`` of the
        list it reads (``_list_null_test``), as its subquery over a NULL
        list gives no rows (conformance SPEC.md, "NULL lists in a
        concatenation", "Missing keys and JSON null")."""
        if self._list_macro_source(self._unwrap(source)) is not None:
            return self._list_null_test(source)
        return self._null_list_guard(source)

    def _null_list_guard(
        self, source: Branch, *, for_size: bool = False
    ) -> Callable[[], None] | None:
        """A function that writes ``<list> IS NOT NULL`` for a list that is
        NULL where CEL fails: a list read from a JSON key (SPEC.md, "Missing
        keys and JSON null"), or a native list column where the dialect
        stores NULL lists (SPEC.md, "NULL list columns"), a repeated JSON
        column, or a split, which is NULL for a NULL string; the last two on
        BigQuery too, which stores no NULL array but may hold a NULL JSON
        value or string; a split only for ``size()`` of ``map()`` or
        ``filter()`` (``for_size``). None otherwise."""
        key_list = self._json_key_list(source)
        if key_list is not None:
            return lambda: self._write_json_key_list_guard(key_list)
        if (
            self._is_native_list_column(source)
            and self._dialect.list_columns_can_be_null()
        ) or self._is_repeated_json_column(source) or (
            for_size and self._is_split_call(source)
        ):
            def write_guard() -> None:
                self._visit_child(source)
                self._w.write(" IS NOT NULL")

            return write_guard
        return None

    def _is_repeated_json_column(self, tree: Branch) -> bool:
        """Whether ``tree`` is a column that a schema declares repeated and
        JSON (``product.notes``), which may be NULL."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree):
            return False
        found: FieldSchema | None = None
        if node.data == "ident":
            name = str(node.children[0])
            if self._is_comprehension_var(name) or name in self._json_variables:
                return False
            for schema in self._schemas.values():
                found = schema.find_field(name)
                if found is not None:
                    break
        elif node.data == "member_dot" and self._obj_is_bare_root(node.children[0]):
            table = self._get_root_ident(node.children[0])
            if table and not self._is_comprehension_var(table):
                table_schema = self._schemas.get(table)
                if table_schema is not None:
                    found = table_schema.find_field(str(node.children[1]))
        return found is not None and found.repeated and (found.is_json or found.is_jsonb)

    def _is_member_dot_array_field(self, tree: Branch) -> bool:
        """Check if a tree represents an array field via schema."""
        node = tree
        while isinstance(node, Tree) and node.data in (
            "expr", "conditionalor", "conditionaland", "relation",
            "addition", "multiplication", "unary", "member", "primary",
        ) and len(node.children) == 1:
            node = node.children[0]
        if isinstance(node, Tree) and node.data == "member_dot":
            table = self._get_root_ident(node.children[0])
            field = str(node.children[1])
            if table:
                return self._is_field_array(table, field)
        if isinstance(node, Tree) and node.data == "ident":
            name = str(node.children[0])
            # Check if it's a known array variable
            for schema in self._schemas.values():
                f = schema.find_field(name)
                if f and f.repeated:
                    return True
        return False

    def _is_field_array(self, table_name: str, field_name: str) -> bool:
        schema = self._schemas.get(table_name)
        if not schema:
            return False
        field = schema.find_field(field_name)
        return field is not None and field.repeated

    def _is_timestamp_field(self, root_name: str, tree: Branch) -> bool:
        """Check if a field is a timestamp type based on schema or naming."""
        # Check the root identifier name directly
        if root_name in self._TIMESTAMP_NAMES:
            return True
        # Also walk the tree to find the leaf ident
        node = tree
        while isinstance(node, Tree) and len(node.children) == 1:
            node = node.children[0]
        if isinstance(node, Tree) and node.data == "ident":
            name = str(node.children[0])
            return name in self._TIMESTAMP_NAMES
        return False

    @staticmethod
    def _is_numeric_literal(tree: Branch) -> bool:
        """Check if a tree is a numeric literal (int or float)."""
        tok = _get_literal_token(tree)
        if tok is None:
            return False
        return _is_int_token(tok) or _is_float_token(tok) or _is_uint_token(tok)

    @staticmethod
    def _is_split_call(tree: Branch) -> bool:
        """Whether ``tree`` is a call of the strings extension's split()."""
        node = tree
        while isinstance(node, Tree) and node.data in (
            "expr", "conditionalor", "conditionaland", "relation",
            "addition", "multiplication", "unary", "member", "primary",
        ) and len(node.children) == 1:
            node = node.children[0]
        return (
            isinstance(node, Tree)
            and node.data == "member_dot_arg"
            and len(node.children) > 1
            and str(node.children[1]) == "split"
        )

    def _is_array_expression(self, tree: Branch) -> bool:
        """Check if a tree produces an array result.

        Detects: schema array fields, list literals, split(), filter(), map(),
        empty typed arrays, and similar array-producing expressions;
        parentheses ignored. A conditional ``c ? a : b`` is one where a
        branch is, nested conditionals included; each branch is read once.
        """
        node = self._unwrap(tree)

        if not isinstance(node, Tree):
            return False

        # List literal
        if node.data == "list_lit":
            return True

        if node.data == "expr" and len(node.children) == 3:
            return self._is_array_expression(node.children[1]) or self._is_array_expression(
                node.children[2]
            )

        # A concatenation of lists: [1] + [2] + [3] nests as ([1] + [2]) + [3]
        if node.data == "addition" and len(node.children) == 2:
            op_node = node.children[0]
            if isinstance(op_node, Tree) and op_node.data == "addition_add":
                return self._is_array_expression(op_node.children[0]) or (
                    self._is_array_expression(node.children[1])
                )
            return False

        # Method calls that produce arrays
        if node.data == "member_dot_arg":
            method_name = str(node.children[1]) if len(node.children) > 1 else ""
            return method_name in ("split", "filter", "map")

        # Schema-based array field detection
        if node.data == "member_dot":
            table = self._get_root_ident(node.children[0])
            field = str(node.children[1])
            if table and self._is_field_array(table, field):
                return True

        # Bare ident that's a known array
        if node.data == "ident":
            name = str(node.children[0])
            for schema in self._schemas.values():
                f = schema.find_field(name)
                if f and f.repeated:
                    return True

        return False

    # ---- Utility helpers ----

    def _get_root_ident(self, tree: TreeT | Token) -> str | None:
        """Get the root identifier name from a tree."""
        node = tree
        while isinstance(node, Tree):
            if node.data == "ident":
                return str(node.children[0])
            if node.data == "member_dot":
                node = node.children[0]
            elif len(node.children) >= 1:
                node = node.children[0]
            else:
                return None
        if isinstance(node, Token) and node.type == "IDENT":
            return str(node)
        return None

    def _get_first_field(self, obj: TreeT | Token, fallback: str) -> str:
        """Get the first field name in a member_dot chain."""
        node = obj
        while isinstance(node, Tree):
            if node.data == "member_dot":
                # If the child of member_dot is the root ident, then the field is children[1]
                child = node.children[0]
                self._get_root_ident(child)
                inner_child = child
                while isinstance(inner_child, Tree) and inner_child.data in ("member", "primary") and len(inner_child.children) == 1:
                    inner_child = inner_child.children[0]
                if isinstance(inner_child, Tree) and inner_child.data == "ident":
                    return str(node.children[1])
                node = node.children[0]
            elif len(node.children) == 1 or id(node) in self._json_list_steps:
                # A list index on a JSON value is a step of its path.
                node = node.children[0]
            else:
                break
        return fallback

    def _get_ident_name(self, tree: Branch) -> str:
        """Extract identifier name from a tree node."""
        node = tree
        while isinstance(node, Tree):
            if node.data == "ident":
                return str(node.children[0])
            if len(node.children) == 1:
                node = node.children[0]
            else:
                raise InvalidArgumentsError(
                    "expected identifier",
                    f"cannot extract identifier from {node.data}",
                )
        if isinstance(node, Token) and node.type == "IDENT":
            return str(node)
        raise InvalidArgumentsError(
            "expected identifier",
            "cannot extract identifier from node",
        )

    def _is_comprehension_var(self, name: str) -> bool:
        return name in self._comprehension_vars

    def _is_duration_expression(self, tree: TreeT | Token) -> bool:
        """Check if a tree is specifically a duration/interval expression."""
        if isinstance(tree, Token):
            return False
        if self._is_accessor_call(tree):
            return False
        if tree.data == "ident_arg":
            func_name = str(tree.children[0])
            return func_name in ("duration", "interval")
        return any(
            self._is_duration_expression(child)
            for child in tree.children
            if isinstance(child, (Tree, Token))
            and not (isinstance(child, Tree) and child.data == "exprlist")
        )

    def _is_duration_call(self, tree: Branch) -> bool:
        """``duration(s)``, parentheses ignored."""
        node = self._unwrap(tree)
        return (
            isinstance(node, Tree)
            and node.data == "ident_arg"
            and bool(node.children)
            and str(node.children[0]) == "duration"
        )

    def _is_duration_value(self, tree: Branch) -> bool:
        """A duration as a value: ``duration(s)``, a duration plus or minus a
        duration (``duration("10s") + duration("1s")``), or a conditional
        with a branch that is one (``c ? duration("1h") : duration("2h")``),
        parentheses ignored. A timestamp shifted by a duration is not one.
        Each node is read once."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree):
            return False
        if node.data == "expr" and len(node.children) == 3:
            return self._is_duration_value(node.children[1]) or self._is_duration_value(
                node.children[2]
            )
        if node.data == "addition" and len(node.children) == 2:
            op_node, rhs = node.children
            return (
                isinstance(op_node, Tree)
                and op_node.data in ("addition_add", "addition_sub")
                and bool(op_node.children)
                and self._is_duration_value(op_node.children[0])
                and self._is_duration_value(rhs)
            )
        return self._is_duration_call(node)

    def _duration_terms(self, op: str, duration: Branch) -> list[tuple[str, Branch]]:
        """``duration`` as the signed durations a timestamp is moved by, in
        order: a sum or difference of ``duration()`` calls is each in turn,
        with the sign it has in the whole, so ``x - (d1 + d2)`` is ``x - d1 -
        d2`` and ``x - (d1 - d2)`` is ``x - d1 + d2`` (conformance SPEC.md,
        "A timestamp moved by a computed duration"). Anything else is the one
        term ``(op, duration)``. Each node is read once."""
        flip = {"+": "-", "-": "+"}
        terms: list[tuple[str, Branch]] = []

        def walk(sign: str, tree: Branch) -> bool:
            node = self._unwrap(tree)
            if (
                isinstance(node, Tree)
                and node.data == "addition"
                and len(node.children) == 2
                and isinstance(node.children[0], Tree)
                and node.children[0].data in ("addition_add", "addition_sub")
                and node.children[0].children
            ):
                op_node, rhs = node.children
                assert isinstance(op_node, Tree)
                inner = sign if op_node.data == "addition_add" else flip[sign]
                return walk(sign, op_node.children[0]) and walk(inner, rhs)
            if self._is_duration_call(node):
                terms.append((sign, tree))
                return True
            return False

        if walk(op, duration) and len(terms) > 1:
            return terms
        return [(op, duration)]

    def _write_temporal_arithmetic(self, op: str, value: Branch, duration: Branch) -> None:
        """``value <op> duration``, where ``value`` is a timestamp, date,
        datetime or time. A sum of durations moves it by each in turn
        (``_duration_terms``): ``TIMESTAMP_ADD(TIMESTAMP_ADD(x, d1), d2)``."""
        terms = self._duration_terms(op, duration)
        if len(terms) > 1:
            kind = self._date_kind(value) or "timestamp"

            def mover(i: int) -> Callable[[], None]:
                if i < 0:
                    return lambda: self._visit_child(value)
                term_op, term = terms[i]
                return lambda: self._write_one_move(kind, term_op, mover(i - 1), term)

            mover(len(terms) - 1)()
            return
        self._write_move(self._date_kind(value) or "timestamp", op, None, duration, value)

    def _write_one_move(
        self,
        kind: str,
        op: str,
        write_moved: Callable[[], None] | None,
        duration: Branch,
        value: Branch | None = None,
    ) -> None:
        """One move of a timestamp, date, datetime or time by a duration or
        an interval: ``value`` written by ``write_moved`` if given, else the
        node ``value``."""
        self._depth += 1
        try:
            self._check_limits()
            self._write_move(kind, op, write_moved, duration, value)
        finally:
            self._depth -= 1

    def _write_move(
        self,
        kind: str,
        op: str,
        write_moved: Callable[[], None] | None,
        duration: Branch,
        value: Branch | None,
    ) -> None:
        if write_moved is None:
            assert value is not None
            moved_value: Branch = value
            write_value = lambda: self._visit_child(moved_value)  # noqa: E731
        else:
            write_value = write_moved
        write_dur = lambda: self._visit_child(duration)  # noqa: E731
        node = self._unwrap(duration)
        if (
            kind == "timestamp"
            and isinstance(node, Tree)
            and node.data == "expr"
            and len(node.children) == 3
        ):
            # A conditional of durations (conformance SPEC.md, "A timestamp
            # moved by a computed duration").
            self._dialect.write_timestamp_conditional_move(
                self._w, op, write_value, write_dur
            )
            return
        if (
            kind == "timestamp"
            and isinstance(node, Tree)
            and node.data == "ident_arg"
            and str(node.children[0]) == "interval"
        ):
            # A CEL timestamp plus or minus interval() (conformance SPEC.md,
            # "Intervals").
            self._dialect.write_timestamp_interval_arithmetic(
                self._w, op, write_value, write_dur
            )
            return
        self._dialect.write_temporal_arithmetic(self._w, op, kind, write_value, write_dur)

    _DATE_KINDS = frozenset({"date", "datetime", "time"})
    _DATE_CONSTRUCTOR_KINDS = {
        "date": "date",
        "current_date": "date",
        "datetime": "datetime",
        "current_datetime": "datetime",
        "time": "time",
    }

    def _date_kind(self, tree: Branch) -> str | None:
        """``"date"``, ``"datetime"`` or ``"time"`` if the expression is known
        to be a SQL DATE, DATETIME or TIME, not a TIMESTAMP: ``date(...)``,
        ``datetime(...)``, ``time(...)``, ``current_date()``,
        ``current_datetime()``, a column declared ``date``, ``datetime`` or
        ``time``, or such a value plus or minus a duration. Otherwise None."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree):
            return None
        if node.data == "ident_arg":
            if not node.children:
                return None
            return self._DATE_CONSTRUCTOR_KINDS.get(str(node.children[0]))
        if node.data == "addition" and len(node.children) == 2:
            op_node, rhs = node.children
            if isinstance(op_node, Tree) and op_node.children:
                lhs = op_node.children[0]
                if self._is_duration_expression(rhs):
                    return self._date_kind(lhs)
                if op_node.data == "addition_add" and self._is_duration_expression(lhs):
                    return self._date_kind(rhs)
            return None
        declared = self._declared_type(node)
        return declared if declared in self._DATE_KINDS else None

    _TIMESTAMP_NAMES = frozenset({"created_at", "updated_at", "timestamp", "ts"})

    def _is_timestamp_expression(self, tree: Branch) -> bool:
        """Whether ``tree`` is known to be a CEL timestamp: ``timestamp(x)``,
        a column declared ``timestamp...`` (or, with no declaration, named as
        ``_is_timestamp_field`` names one), or such a value plus or minus a
        duration (``_timestamp_shifts``). A date, datetime or time
        (``_date_kind``) is not."""
        node = self._unwrap(tree)
        if not isinstance(node, Tree):
            return False
        if node.data == "ident_arg":
            return (
                bool(node.children)
                and str(node.children[0]) == "timestamp"
                and len(_children(node.children[1] if len(node.children) > 1 else None)) == 1
            )
        if node.data == "addition":
            return bool(self._timestamp_shifts(node)[1])
        if node.data not in ("ident", "member_dot"):
            return False
        declared = self._declared_type(node)
        if declared is not None:
            return declared.startswith("timestamp")
        if node.data == "ident":
            name = str(node.children[0])
            return not self._is_comprehension_var(name) and name in self._TIMESTAMP_NAMES
        return str(node.children[1]) in self._TIMESTAMP_NAMES and not self._is_json_variable_root(
            self._get_root_ident(node.children[0])
        )

    def _timestamp_shifts(self, tree: Branch) -> tuple[Branch, list[tuple[str, Branch]]]:
        """``tree`` as a timestamp and the durations added to (``+``) or
        subtracted from (``-``) it, in order: ``(created_at + d1) - d2`` is
        ``created_at`` with ``[("+", d1), ("-", d2)]``. Anything that is not a
        timestamp plus or minus a duration is itself with no shifts. A shift
        is read as ``_visit_addition`` reads temporal arithmetic: for ``+``,
        the duration is the operand that is one when the other is not."""
        node = self._unwrap(tree)
        if not (
            isinstance(node, Tree) and node.data == "addition" and len(node.children) == 2
        ):
            return tree, []
        op_node, rhs = node.children
        if not (isinstance(op_node, Tree) and op_node.children):
            return tree, []
        lhs = op_node.children[0]
        if op_node.data == "addition_add":
            if self._is_duration_expression(lhs) and not self._is_duration_expression(rhs):
                value, duration, op = rhs, lhs, "+"
            else:
                value, duration, op = lhs, rhs, "+"
        elif op_node.data == "addition_sub":
            value, duration, op = lhs, rhs, "-"
        else:
            return tree, []
        # A shifted timestamp holds a duration but is not one:
        # ``updated_at - (created_at + duration("1h"))`` is a difference of
        # two timestamps, not a shift of updated_at.
        if not (
            isinstance(duration, (Tree, Token))
            and self._is_duration_expression(duration)
            and not self._is_timestamp_expression(duration)
        ):
            return tree, []
        # ``value`` is read once. An addition is a timestamp exactly when it
        # has shifts (``_is_timestamp_expression``): asking that and then for
        # its shifts made a chain of n shifts take 2^n calls.
        base, shifts = self._timestamp_shifts(value)
        if shifts:
            return base, [*shifts, *self._duration_terms(op, duration)]
        value_node = self._unwrap(value)
        if isinstance(value_node, Tree) and value_node.data == "addition":
            return tree, []
        if not self._is_timestamp_expression(value):
            return tree, []
        return value, self._duration_terms(op, duration)

    def _write_julian_day_operand(self, tree: Branch) -> None:
        """An operand of a comparison of two timestamps on SQLite, through
        ``Dialect.write_timestamp_comparison_operand``: the timestamp (the
        argument of ``timestamp(x)`` as it is written, a literal string or
        any other expression), and the
        modifiers of the durations added to or subtracted from it
        (conformance SPEC.md, "Timestamp comparisons on SQLite")."""
        shifts: list[tuple[str, Branch]] = []
        value: Branch = tree
        digits: int | None = None
        unix_seconds = False
        steps = 0

        def step(into: Branch) -> None:
            # Stepping from value into a node below it, through a move or an
            # identity cast, counts the levels visiting would, under the
            # same limits.
            nonlocal steps
            levels = max(_edges_to(value, into) - 1, 1)
            steps += levels
            self._depth += levels
            self._check_limits()

        try:
            while True:
                base, inner = self._timestamp_shifts(value)
                if inner:
                    step(base)
                shifts = [*inner, *shifts]
                value = base
                node = self._unwrap(base)
                if not (
                    isinstance(node, Tree)
                    and node.data == "ident_arg"
                    and str(node.children[0]) == "timestamp"
                ):
                    break
                args = _children(node.children[1] if len(node.children) > 1 else None)
                if len(args) != 1:
                    break
                # timestamp(x) is julianday(x), the literal or other string as
                # it is: julianday(datetime(x)) would drop a fraction of a
                # second. timestamp(x) of a timestamp is x, so the moves
                # around and inside it are collected together:
                # timestamp(created_at + d) is julianday(created_at, m).
                step(args[0])
                value = args[0]
                if not self._is_timestamp_expression(value):
                    digits = self._timestamp_literal_fraction_digits(value)
                    unix_seconds = digits is None and self._is_int_expression(value)
                    break

            def write_value() -> None:
                if unix_seconds:
                    self._write_with_json_int_cast(value)
                else:
                    self._visit_child(value)

            def shift_writer(duration: Branch) -> Callable[[], None]:
                return lambda: self._visit_child(duration)

            self._dialect.write_timestamp_comparison_operand(
                self._w,
                write_value,
                [(op, shift_writer(duration)) for op, duration in shifts],
                digits,
                unix_seconds=unix_seconds,
            )
        finally:
            self._depth -= steps

    def _is_timestamp_or_duration_context(self, lhs: Branch, rhs: Branch) -> bool:
        """Detect if this is a timestamp/duration arithmetic context.

        We detect this by looking for duration() or interval() or timestamp() calls,
        or known timestamp field names in the expression trees.
        """
        return self._tree_has_temporal(lhs) or self._tree_has_temporal(rhs)

    def _tree_has_temporal(self, tree: TreeT | Token) -> bool:
        """Check if a tree contains temporal expressions (duration, interval, timestamp, etc.)."""
        if isinstance(tree, Token):
            return False
        if self._is_accessor_call(tree):
            # created_at.getMonth() is an int, whatever its operand is.
            return False
        if tree.data == "ident_arg":
            func_name = str(tree.children[0])
            return func_name in (
                "duration", "interval", "timestamp", "date", "time",
                "datetime", "current_date", "current_datetime",
            )
        if tree.data == "ident":
            name = str(tree.children[0])
            return name in (
                "created_at", "updated_at", "birthday", "fixed_time",
                "scheduled_at",
            )
        return any(
            self._tree_has_temporal(child)
            for child in tree.children
            if isinstance(child, (Tree, Token))
        )

    @staticmethod
    def _process_escapes(s: str) -> str:
        """Process CEL string escape sequences."""
        result = []
        i = 0
        while i < len(s):
            if s[i] == "\\" and i + 1 < len(s):
                nxt = s[i + 1]
                if nxt == "n":
                    result.append("\n")
                    i += 2
                elif nxt == "t":
                    result.append("\t")
                    i += 2
                elif nxt == "r":
                    result.append("\r")
                    i += 2
                elif nxt == "\\":
                    result.append("\\")
                    i += 2
                elif nxt == "'":
                    result.append("'")
                    i += 2
                elif nxt == '"':
                    result.append('"')
                    i += 2
                elif nxt == "0":
                    result.append("\0")
                    i += 2
                elif nxt == "x" and i + 3 < len(s):
                    hex_val = s[i + 2 : i + 4]
                    try:
                        result.append(chr(int(hex_val, 16)))
                        i += 4
                    except ValueError:
                        result.append(s[i])
                        i += 1
                elif nxt == "u" and i + 5 < len(s):
                    hex_val = s[i + 2 : i + 6]
                    try:
                        result.append(chr(int(hex_val, 16)))
                        i += 6
                    except ValueError:
                        result.append(s[i])
                        i += 1
                else:
                    result.append(s[i])
                    result.append(nxt)
                    i += 2
            else:
                result.append(s[i])
                i += 1
        return "".join(result)
