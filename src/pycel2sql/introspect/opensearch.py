"""OpenSearch index mappings as schemas.

An OpenSearch index mapping, as returned by ``GET /<index>/_mapping``, is
turned into a :class:`~pycel2sql.schema.Schema`:

- a scalar field becomes a field whose ``type`` is its CEL type name
  (``keyword`` -> ``string``, ``long`` -> ``int``, ``date`` -> ``timestamp``,
  see :func:`opensearch_type_to_cel`);
- an ``object`` field (or a field with ``properties`` and no ``type``) becomes
  a field of type ``object`` whose ``schema`` holds its sub-fields, addressed
  by dot path (``p.dims.width``);
- a ``nested`` field becomes a repeated field of type ``nested``
  (``element_type`` ``nested``) whose ``schema`` holds the fields of one
  nested document, iterated by comprehensions
  (``p.variants.exists(v, v.sku == "A")``);
- a ``flat_object`` field is a JSON field (``is_json``).

Multi-fields (``fields``) are ignored, fields are listed in name order, and
nesting is limited to 32 levels. Everything here uses only the standard
library: :func:`schema_from_mapping` takes the mapping JSON, and
:func:`introspect_opensearch` fetches it over HTTP with ``urllib``.
"""

from __future__ import annotations

import base64
import json
import re
import ssl
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from typing import Any

from pycel2sql._errors import IntrospectionError
from pycel2sql.schema import FieldSchema, Schema

# OpenSearch index naming rules: lowercase, must not start with _, - or +,
# and none of \ / * ? " < > | , # : or whitespace. The name is only used as a
# URL path segment, but it is validated so that an alias pattern or wildcard
# never reaches the API.
_VALID_INDEX_NAME = re.compile(r"^[a-z0-9][a-z0-9_.+-]{0,254}$")

# The deepest object/nested nesting followed.
MAX_MAPPING_DEPTH = 32

_CEL_TYPES: dict[str, str] = {
    **dict.fromkeys(
        (
            "keyword", "text", "ip", "constant_keyword", "wildcard",
            "match_only_text", "search_as_you_type",
        ),
        "string",
    ),
    **dict.fromkeys(("byte", "short", "integer", "long", "unsigned_long"), "int"),
    **dict.fromkeys(("float", "half_float", "scaled_float", "double"), "double"),
    "boolean": "bool",
    "binary": "bytes",
    "date": "timestamp",
    "date_nanos": "timestamp",
}


def opensearch_type_to_cel(type_name: str) -> str:
    """The CEL type name of an OpenSearch field type.

    ``string``, ``int``, ``double``, ``bool``, ``bytes`` or ``timestamp``;
    ``dyn`` for anything else (an object without known properties,
    ``flat_object``, geo types, ...).
    """
    return _CEL_TYPES.get(type_name.lower(), "dyn")


def parse_mapping(mapping: str | bytes | Mapping[str, Any]) -> list[FieldSchema]:
    """The fields of the ``mappings`` object of one index.

    ``mapping`` is that object, as JSON text or as the decoded value:
    ``{"properties": {"name": {"type": "keyword"}, ...}}``. A mapping with no
    ``properties`` gives no fields.

    Raises:
        IntrospectionError: If the mapping is empty, is not valid JSON, is not
            an object, or nests deeper than ``MAX_MAPPING_DEPTH``.
    """
    if isinstance(mapping, str | bytes):
        if not mapping:
            raise IntrospectionError("invalid OpenSearch mapping", "empty mapping")
        try:
            decoded = json.loads(mapping)
        except ValueError as exc:
            raise IntrospectionError(
                "invalid OpenSearch mapping", f"malformed mapping: {exc}", exc
            ) from exc
    else:
        decoded = mapping
    if not isinstance(decoded, Mapping):
        raise IntrospectionError(
            "invalid OpenSearch mapping",
            f"malformed mapping: expected an object, got {type(decoded).__name__}",
        )
    return _properties_to_fields(decoded.get("properties"), 0)


def schema_from_mapping(mapping: str | bytes | Mapping[str, Any]) -> Schema:
    """A :class:`Schema` built from the ``mappings`` object of one index.

    See :func:`parse_mapping`.
    """
    return Schema(parse_mapping(mapping))


def schemas_from_mapping_response(
    response: str | bytes | Mapping[str, Any],
) -> dict[str, Schema]:
    """Schemas from the whole response of ``GET /<index>/_mapping``.

    The response is keyed by index name, each holding a ``mappings`` object:
    ``{"products": {"mappings": {"properties": {...}}}}``. The result is keyed
    the same way.

    Raises:
        IntrospectionError: If the response is not that shape, or an index has
            no mapped fields.
    """
    if isinstance(response, str | bytes):
        try:
            response = json.loads(response)
        except ValueError as exc:
            raise IntrospectionError(
                "invalid OpenSearch mapping response", f"malformed response: {exc}", exc
            ) from exc
    if not isinstance(response, Mapping):
        raise IntrospectionError(
            "invalid OpenSearch mapping response", "the response is not a JSON object"
        )
    schemas: dict[str, Schema] = {}
    for index, entry in response.items():
        if not isinstance(entry, Mapping) or not isinstance(entry.get("mappings"), Mapping):
            raise IntrospectionError(
                "invalid OpenSearch mapping response",
                f"index {index!r} has no mappings object",
            )
        fields = parse_mapping(entry["mappings"])
        if not fields:
            raise IntrospectionError(
                "invalid OpenSearch mapping", f"index {index!r} has no mapped fields"
            )
        schemas[str(index)] = Schema(fields)
    return schemas


def introspect_opensearch(
    base_url: str,
    *,
    table_names: list[str],
    headers: Mapping[str, str] | None = None,
    username: str | None = None,
    password: str | None = None,
    timeout: float = 10.0,
    ssl_context: ssl.SSLContext | None = None,
) -> dict[str, Schema]:
    """Load index mappings with ``GET /<index>/_mapping`` over HTTP.

    Args:
        base_url: The cluster URL, such as ``"https://localhost:9200"``.
        table_names: Index names (or aliases). Each result is keyed by the
            name given, whatever concrete index an alias resolves to.
        headers: Extra request headers.
        username: Basic-auth user name, with ``password``.
        password: Basic-auth password.
        timeout: Seconds to wait for each request.
        ssl_context: TLS settings, such as a context that trusts the
            cluster's CA.

    Returns:
        Mapping of index name to :class:`Schema`.

    Raises:
        IntrospectionError: If an index name is not a valid OpenSearch index
            name, the request fails, or the mapping is not usable.
    """
    request_headers = {"Accept": "application/json", **(headers or {})}
    if username is not None:
        token = base64.b64encode(f"{username}:{password or ''}".encode()).decode("ascii")
        request_headers["Authorization"] = f"Basic {token}"

    schemas: dict[str, Schema] = {}
    for index in table_names:
        if not _VALID_INDEX_NAME.match(index):
            raise IntrospectionError(
                "invalid index name", f"invalid index name {index!r}"
            )
        url = f"{base_url.rstrip('/')}/{urllib.parse.quote(index)}/_mapping"
        request = urllib.request.Request(url, headers=request_headers, method="GET")
        try:
            with urllib.request.urlopen(request, timeout=timeout, context=ssl_context) as resp:
                body = resp.read()
        except (urllib.error.URLError, OSError) as exc:
            raise IntrospectionError(
                "failed to load the OpenSearch mapping",
                f"failed to get mapping for index {index!r}: {exc}",
                exc,
            ) from exc
        by_index = schemas_from_mapping_response(body)
        schema = by_index.get(index)
        if schema is None:
            # The name may be an alias; the response is keyed by the
            # concrete index.
            if len(by_index) != 1:
                raise IntrospectionError(
                    "invalid OpenSearch mapping response",
                    f"mapping response for {index!r} contains {len(by_index)} indices",
                )
            schema = next(iter(by_index.values()))
        schemas[index] = schema
    return schemas


def _properties_to_fields(props: Any, depth: int) -> list[FieldSchema]:
    if depth > MAX_MAPPING_DEPTH:
        raise IntrospectionError(
            "invalid OpenSearch mapping",
            f"mapping nesting exceeds {MAX_MAPPING_DEPTH} levels",
        )
    if props is None:
        return []
    if not isinstance(props, Mapping):
        raise IntrospectionError(
            "invalid OpenSearch mapping", "malformed mapping: properties is not an object"
        )
    fields: list[FieldSchema] = []
    for name in sorted(props):
        node = props[name]
        if not isinstance(node, Mapping):
            raise IntrospectionError(
                "invalid OpenSearch mapping",
                f"malformed mapping: field {name!r} is not an object",
            )
        type_name = str(node.get("type") or "").lower()
        if type_name == "nested":
            fields.append(
                FieldSchema(
                    name=name,
                    type="nested",
                    repeated=True,
                    dimensions=1,
                    element_type="nested",
                    schema=_properties_to_fields(node.get("properties"), depth + 1),
                )
            )
        elif type_name in ("object", ""):
            # A field with properties and no explicit type is an object.
            fields.append(
                FieldSchema(
                    name=name,
                    type="object",
                    schema=_properties_to_fields(node.get("properties"), depth + 1),
                )
            )
        elif type_name == "flat_object":
            fields.append(FieldSchema(name=name, type="dyn", is_json=True))
        else:
            fields.append(FieldSchema(name=name, type=opensearch_type_to_cel(type_name)))
    return fields
