import pytest
import yaml

from tests.mg_sql import MG, model_sql, public_columns, sql_type


@pytest.mark.parametrize(("layer", "count"), [("fm", 22), ("sip", 8)])
def test_mg_contract(layer: str, count: int) -> None:
    (model,) = yaml.safe_load((MG / layer / "schema.yml").read_text())["models"]
    assert model["name"] == f"mg_2020_{layer}"
    assert model["config"]["meta"]["spatial"] is True
    columns = model["columns"]
    assert len(columns) == count
    assert [c["name"] for c in columns] == public_columns(layer)
    for column in columns:
        name = column["name"]
        assert column["data_type"] == sql_type(name)
        required = name in {"cvegeo", "cveft", "geometry"}
        assert column.get("constraints", []) == (
            [{"type": "not_null"}] if required else []
        )
    if layer == "fm":
        primary, key, geometry = model["constraints"]
        assert primary == {"type": "primary_key", "columns": ["cvegeo", "cveft"]}
        assert key == {"type": "check", "expression": "length(cvegeo) = 16"}
        geometry_type = "in ('ST_LineString', 'ST_MultiLineString')"
    else:
        key, geometry = model["constraints"]
        assert key == {"type": "check", "expression": "length(cvegeo) in (9, 13, 16)"}
        geometry_type = "= 'ST_Point'"
    assert geometry == {
        "type": "check",
        "expression": (
            f"ST_GeometryType(geometry) {geometry_type} "
            "and ST_SRID(geometry) = 6372 and ST_IsValid(geometry) "
            "and not ST_IsEmpty(geometry)"
        ),
    }
    assert model_sql(layer) == " ".join(
        [
            "select",
            ", ".join(public_columns(layer)),
            f'from "staging"."mg_2020_{layer}_prepared"',
        ]
    )
