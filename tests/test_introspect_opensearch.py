"""OpenSearch mapping provider tests.

Ports cel2sql Go's opensearch/provider_test.go with its testdata/mapping.json.
Go's CEL type-provider tests become checks of the FieldSchema types, which is
what pycel2sql reads; the HTTP loader runs against a local stub server.
"""

import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import pytest

from pycel2sql import convert, introspect
from pycel2sql._errors import IntrospectionError, UnsupportedDialectFeatureError
from pycel2sql.dialect.opensearch import OpenSearchDialect
from pycel2sql.introspect.opensearch import (
    MAX_MAPPING_DEPTH,
    introspect_opensearch,
    opensearch_type_to_cel,
    parse_mapping,
    schema_from_mapping,
    schemas_from_mapping_response,
)
from pycel2sql.schema import FieldSchema

MAPPING = (Path(__file__).parent / "testdata" / "opensearch" / "mapping.json").read_text(
    encoding="utf-8"
)


def by_name(fields: list[FieldSchema]) -> dict[str, FieldSchema]:
    return {f.name: f for f in fields}


class TestParseMapping:
    def test_fields(self) -> None:
        fields = parse_mapping(MAPPING)
        assert [f.name for f in fields] == [
            "active", "created_at", "description", "dims", "extra",
            "name", "price", "stock", "variants",
        ]
        f = by_name(fields)
        assert f["name"].type == "string"
        assert f["description"].type == "string"
        assert f["description"].schema == [], "multi-fields are not schema fields"
        assert f["price"].type == "double"
        assert f["stock"].type == "int"
        assert f["active"].type == "bool"
        assert f["created_at"].type == "timestamp"

        dims = f["dims"]
        assert dims.type == "object"
        assert not dims.repeated
        assert [c.name for c in dims.schema] == ["height", "width"]
        assert dims.schema[1].type == "double"

        variants = f["variants"]
        assert variants.type == "nested"
        assert variants.repeated
        assert variants.dimensions == 1
        assert variants.element_type == "nested"
        assert [c.name for c in variants.schema] == ["attrs", "qty", "sku"]
        attrs = variants.schema[0]
        assert attrs.type == "object"
        assert [(c.name, c.type) for c in attrs.schema] == [("color", "string")]

        assert f["extra"].is_json
        assert f["extra"].type == "dyn"

    def test_decoded_value(self) -> None:
        assert parse_mapping(json.loads(MAPPING)) == parse_mapping(MAPPING)
        assert parse_mapping(MAPPING.encode()) == parse_mapping(MAPPING)

    def test_errors(self) -> None:
        for bad in ("", b"", '{"properties": ', "[]", '{"properties": []}',
                    '{"properties": {"a": 1}}'):
            with pytest.raises(IntrospectionError):
                parse_mapping(bad)
        assert parse_mapping("{}") == []

    def test_depth_limit(self) -> None:
        # The root's properties are level 0; levels 0 to MAX_MAPPING_DEPTH are read.
        node: dict[str, Any] = {"type": "keyword"}
        for _ in range(MAX_MAPPING_DEPTH + 1):
            node = {"properties": {"a": node}}
        assert len(parse_mapping(node)) == 1
        with pytest.raises(IntrospectionError):
            parse_mapping({"properties": {"a": node}})

    def test_other_types(self) -> None:
        want = {
            "ip": "string", "binary": "bytes", "half_float": "double",
            "date_nanos": "timestamp", "geo_point": "dyn", "unsigned_long": "int",
            "scaled_float": "double", "match_only_text": "string", "KEYWORD": "string",
        }
        for os_type, cel_type in want.items():
            assert opensearch_type_to_cel(os_type) == cel_type, os_type


class TestMappingResponse:
    def test_keyed_by_index(self) -> None:
        response = {"products": {"mappings": json.loads(MAPPING)}}
        schemas = schemas_from_mapping_response(json.dumps(response))
        assert list(schemas) == ["products"]
        assert schemas["products"].find_field("price") is not None

    @pytest.mark.parametrize(
        "response",
        ['{"products": {}}', '{"products": {"mappings": {}}}', "[1]", "{"],
    )
    def test_errors(self, response: str) -> None:
        with pytest.raises(IntrospectionError):
            schemas_from_mapping_response(response)


class TestEndToEndConversion:
    SCHEMAS = {"p": schema_from_mapping(MAPPING)}

    @pytest.mark.parametrize(
        ("cel", "want"),
        [
            (
                'p.dims.width > 10.0 && p.variants.exists(v, v.sku == "A")',
                "p.dims.width > 10.0 AND nested(p.variants.sku, p.variants) = 'A'",
            ),
            # A typed field of a nested document is no JSON number.
            ("p.variants.exists(v, 0 < v.qty)", "nested(p.variants.qty, p.variants) > 0"),
            (
                'p.variants.exists(v, v.attrs.color == "red")',
                "nested(p.variants.attrs.color, p.variants) = 'red'",
            ),
            # A keyword field may hold several values.
            ('p.name.exists(n, n == "a")', "p.name = 'a'"),
            ("!p.active || p.stock == 0", "p.active = false OR p.stock = 0"),
            (
                'p.name in ["a", "b"] && p.created_at < timestamp("2024-06-01T00:00:00Z")',
                "p.name IN ('a', 'b') AND p.created_at < CAST('2024-06-01T00:00:00Z' AS TIMESTAMP)",
            ),
            ("has(p.dims.height)", "p.dims.height IS NOT NULL"),
            ('p.extra.color == "red"', "p.extra.color = 'red'"),
        ],
    )
    def test_convert(self, cel: str, want: str) -> None:
        assert convert(cel, dialect=OpenSearchDialect(), schemas=self.SCHEMAS) == want

    @pytest.mark.parametrize(
        "cel",
        [
            "p.variants.all(v, v.qty > 0)",
            # Two comparisons may each match a different nested document.
            'p.variants.exists(v, v.qty > 0 && v.attrs.color == "red")',
            "!p.variants.exists(v, v.qty > 0)",
            # Elements of a nested field are objects, a keyword's are strings.
            'p.variants.exists(v, v == "a")',
            'p.name.exists(n, n.first == "a")',
            # An object field is not a list.
            "p.dims.exists(d, d.width > 1.0)",
        ],
    )
    def test_rejected(self, cel: str) -> None:
        with pytest.raises(UnsupportedDialectFeatureError):
            convert(cel, dialect=OpenSearchDialect(), schemas=self.SCHEMAS)


# ---------------------------------------------------------------------------
# HTTP loader
# ---------------------------------------------------------------------------


class _Handler(BaseHTTPRequestHandler):
    requests: list[tuple[str, str | None]] = []

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        type(self).requests.append((self.path, self.headers.get("Authorization")))
        if self.path == "/products/_mapping":
            body = {"products": {"mappings": json.loads(MAPPING)}}
        elif self.path == "/alias/_mapping":
            body = {"products-000001": {"mappings": json.loads(MAPPING)}}
        elif self.path == "/two/_mapping":
            body = {"a": {"mappings": json.loads(MAPPING)}, "b": {"mappings": json.loads(MAPPING)}}
        else:
            self.send_response(404)
            self.end_headers()
            return
        payload = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        pass


@pytest.fixture
def server() -> Iterator[str]:
    _Handler.requests = []
    httpd = HTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}"
    finally:
        httpd.shutdown()
        httpd.server_close()


class TestIntrospectOpenSearch:
    def test_loads_index(self, server: str) -> None:
        schemas = introspect_opensearch(server, table_names=["products"])
        assert list(schemas) == ["products"]
        assert schemas["products"].find_field("variants") is not None
        assert _Handler.requests == [("/products/_mapping", None)]

    def test_dispatch_and_basic_auth(self, server: str) -> None:
        schemas = introspect(
            "opensearch", server + "/", table_names=["products"], username="u", password="p"
        )
        assert "products" in schemas
        assert _Handler.requests == [("/products/_mapping", "Basic dTpw")]

    def test_alias_resolves_to_one_index(self, server: str) -> None:
        schemas = introspect_opensearch(server, table_names=["alias"])
        assert list(schemas) == ["alias"]

    def test_alias_to_many_indices(self, server: str) -> None:
        with pytest.raises(IntrospectionError):
            introspect_opensearch(server, table_names=["two"])

    def test_http_error(self, server: str) -> None:
        with pytest.raises(IntrospectionError):
            introspect_opensearch(server, table_names=["missing"])

    @pytest.mark.parametrize(
        "name", ["", "_hidden", "-leading", "Upper", "a/b", "idx; DROP", "logs-*", "a b", "a,b"]
    )
    def test_rejects_invalid_names(self, name: str) -> None:
        with pytest.raises(IntrospectionError, match="invalid index name"):
            introspect_opensearch("http://127.0.0.1:9", table_names=[name])
