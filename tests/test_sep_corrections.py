"""Synthetic EPSG:6372 premises. No reserved sites or live database queries."""

from collections import Counter
from sqlite3 import Row

import pandas as pd
import pytest
from shapely.geometry import Point, box

from tests.education_sql import report_sql, stage_education
from tests.formato_911_helpers import report
from tests.sql_helpers import DBT, render_sql, sqlite_database

Report = dict[str, str | int | None]
Evidence = dict[str, object]
IMIP = "imip_2025-2026/Primarias_2025-2026/71"


def _reports(**changes: str | int | None) -> list[Report]:
    earlier = report(
        entidad="08",
        municipio="037",
        clavecct="A",
        n_cct="José Martí, Plantel 2",
        domicilio="Av. Constitución Nte. Ext. 12",
    )
    later = earlier | {
        "periodo": "I2526",
        "n_cct": " JOSE  MARTI PLANTEL 2",
        "domicilio": "AVENIDA CONSTITUCION NORTE #12",
        "insc_t": 108,
        "aula_u_t": 4,
    }
    return [earlier | changes, later | changes]


def _point(x: int) -> bytes:
    return Point(x, 100).wkb


def _entry(year: int, x: int | None, **changes: object) -> Evidence:
    return {
        "cv_cct": "A",
        "catalogue_year": year,
        "c_nombre": "JOSÉ MARTÍ PLANTEL 2",
        "inmueble_c_vialidad_principal": "AVDA. CONSTITUCIÓN NORTE",
        "inmueble_n_extnum": "12",
        "inmueble_c_nom_asen": "Colonia México",
        "inmueble_cv_loc": "1" if year == 2024 else None,
        "longitud": str(-106.5 + x / 100_000) if x is not None else "ND",
        "latitud": "31.74",
        "geometry": _point(x) if x is not None else None,
    } | changes


def _imip(x: int, **changes: object) -> Evidence:
    return {
        "clave": "A",
        "nivel": "PRIMARIA",
        "turno": "MATUTINO",
        "nombre": "José Martí Plantel 2",
        "direccion": "Av. Constitución Norte Núm. 12",
        "geometry": _point(x),
        "edition": "2025-2026",
        "layer": "Primarias_2025-2026",
        "source_record": 71,
        "unknown_shift": False,
        "talumnos": 9999,
    } | changes


def _run(
    reports: list[Report],
    entries: list[Evidence],
    imip: list[Evidence],
    **thresholds: int,
) -> list[Row]:
    boundary = pd.DataFrame(
        {"cvegeo": ["08037"], "geometry": [box(0, 0, 20_000, 200).wkb]}
    )
    with sqlite_database() as db:
        stage_education(
            db,
            pd.DataFrame(reports, dtype=object),
            pd.DataFrame(entries),
            boundary,
            pd.DataFrame(imip) if imip else None,
        )
        sql = report_sql(**thresholds)
        assert "denue" not in sql.lower()
        db.execute("create table sep_formato_911 as " + sql)
        model = (DBT / "models/education/sep_centros_trabajo.sql").read_text()
        db.execute(
            "create table sep_centros_trabajo as " + render_sql(model.split("}}", 1)[1])
        )
        # Confirm that neither source observations nor report counts changed.
        assert Counter(
            db.execute(
                "select catalogue_year, cv_cct, geometry from sep_centros_trabajo"
            )
        ) == Counter((e["catalogue_year"], e["cv_cct"], e["geometry"]) for e in entries)
        db.row_factory = Row
        rows = db.execute(
            "select * from sep_formato_911 order by clavecct, turno, periodo"
        ).fetchall()
        assert Counter(row[:156] for row in rows) == Counter(
            tuple(r.values()) for r in reports
        )
        return rows


def test_corrections_preserve_shifts_originals_and_counts() -> None:
    reports = _reports() + _reports(
        turno="2", n_turno="VESPERTINO", insc_t=19, aula_u_t=3
    )
    entries = [_entry(2024, None), _entry(2025, -10)]
    candidates = [
        _imip(10),
        _imip(11, turno="VESPERTINO", source_record=72),
        _imip(11, turno="VESPERTINO", source_record=73),
        _imip(200, nivel="PREESCOLAR"),
        _imip(500, clave="B"),
    ]
    rows = _run(reports, entries, candidates)
    assert [r[-5:] for r in rows] == [
        (_point(10), "corrected", IMIP, "exact_imip", None),
        (_point(10), "corrected", IMIP, "exact_imip", 20),
        (None, "unresolved", None, "ambiguous_imip", None),
        (None, "unresolved", None, "ambiguous_imip", None),
    ]


@pytest.mark.parametrize("year", [2024, 2025])
def test_alternate_catalogue_both_directions(year: int) -> None:
    rows = _run(_reports(), [_entry(year, 50)], [_imip(0)])
    retained, corrected = rows if year == 2024 else rows[::-1]
    source = f"sep_{year}"
    assert retained[-5:] == (_point(50), "retained", source, "credible_original", 0)
    assert corrected[-5:] == (
        _point(50),
        "corrected",
        source,
        "alternate_catalogue",
        None,
    )


@pytest.mark.parametrize(
    ("paired", "alternate", "municipal"),
    [(100, 151, 125), (100, 125, 151), (125, 100, 151), (None, 100, 151), (0, 0, -51)],
)
def test_every_pair_must_agree(
    paired: int | None, alternate: int, municipal: int
) -> None:
    entries = [_entry(2024, paired), _entry(2025, alternate)]
    candidates = [_imip(municipal)]
    earlier, later = _run(_reports(), entries, candidates)
    assert (
        earlier[-5:]
        == later[-5:]
        == (None, "unresolved", None, "position_conflict", None)
    )
    earlier, later = _run(_reports(), entries, candidates, sep_agreement_m=51)
    assert earlier["geometry"] == _point(paired if paired is not None else alternate)
    assert later["geometry"] == _point(alternate)


def test_placeholder_cannot_transfer_or_veto_a_distant_recovery() -> None:
    reports = _reports() + [
        _reports(clavecct=str(i), domicilio=f"Calle {i}")[0] for i in range(1, 10)
    ]
    entries = [
        _entry(2024, 10_050, cv_cct=r["clavecct"])
        for r in reports
        if r["periodo"] == "I2425"
    ]
    entries.append(_entry(2025, 10_050))
    rows = _run(reports, entries, [_imip(50)])
    assert rows[-2][-5:] == (_point(50), "corrected", IMIP, "exact_imip", 10_000)
    # That same projected point cannot supply an IMIP replacement either.
    rows = _run(reports, entries, [_imip(10_050)])
    assert rows[-2][-5:] == (None, "unresolved", None, "imip_placeholder", None)
    entries[-1] = _entry(2025, 50)
    rows = _run(reports, entries, [_imip(55)])
    assert rows[-2][-5:] == (
        _point(50),
        "corrected",
        "sep_2025",
        "alternate_catalogue",
        10_000,
    )
    # A conflict in the placeholder record's address still requires review.
    entries[0]["inmueble_n_extnum"] = "13"
    rows = _run(reports, entries, [_imip(55)])
    assert rows[-2][-5:] == (None, "unresolved", None, "identity_conflict", None)
    assert rows[-1]["location_status"] == "retained"


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"n_cct": "José Martí Plantel 3"}, "name_changed_or_missing"),
        ({"domicilio": "Av Constitución Sur 12"}, "address_changed_or_missing"),
        ({"localidad": "0643"}, "possible_relocation"),
        ({"n_turno": "UNITARIA"}, "shift_changed"),
        ({"turno": "2", "n_turno": "VESPERTINO"}, "missing_counterpart"),
        ({"nivel": "PREESCOLAR"}, "missing_counterpart"),
    ],
)
def test_continuity_blocks_replacements_only(change: Report, reason: str) -> None:
    earlier, later = _reports()
    later.update(change)
    rows = _run([earlier, later], [_entry(2025, 20)], [_imip(20)])
    missing = next(r for r in rows if r["periodo"] == "I2425")
    assert missing[-5:] == (None, "unresolved", None, reason, None)


def test_original_survives_missing_counterpart() -> None:
    earlier = _reports()[0]
    assert (
        _run([earlier], [_entry(2024, 20)], [_imip(300)])[0]["location_status"]
        == "retained"
    )


def test_unknown_municipal_shift_blocks_either_replacement() -> None:
    rows = _run(
        _reports(),
        [_entry(2025, 20)],
        [_imip(20, turno="UNITARIA", unknown_shift=True)],
    )
    assert rows[0][-5:] == (None, "unresolved", None, "unknown_shift", None)
    assert rows[1]["location_status"] == "retained"


@pytest.mark.parametrize(
    "address",
    ["DOMICILIO CONOCIDO", "Calle sin nombre", "SIN NÚMERO", "", None, "12"],
)
def test_generic_street_never_suffices(address: str | None) -> None:
    rows = _run(_reports(domicilio=address), [], [_imip(20, direccion=address)])
    assert all(r["location_status"] == "unresolved" for r in rows)


def test_generic_names_and_missing_streets_cannot_establish_identity() -> None:
    rows = _run(_reports(n_cct="SIN NOMBRE"), [], [_imip(20, nombre="SIN NOMBRE")])
    assert all(r["location_status"] == "unresolved" for r in rows)
    entries = [_entry(2025, 20, inmueble_c_vialidad_principal=None)]
    rows = _run(_reports(), entries, [_imip(20, direccion=None)])
    assert rows[0][-5:] == (None, "unresolved", None, "incomplete_identity", None)


@pytest.mark.parametrize(
    "changes",
    [
        {"nombre": "José Martí Plantel 3"},
        {"direccion": "Av Constitución Norte Interior 12"},
        {"direccion": "Av Constitución Norte 13"},
    ],
)
def test_municipal_identity_conflict_blocks_selection(changes: Evidence) -> None:
    rows = _run(_reports(), [_entry(2025, 20)], [_imip(20, **changes)])
    assert all(
        r[-5:] == (None, "unresolved", None, "identity_conflict", None) for r in rows
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"c_nombre": "José Martí Plantel 3"},
        {"inmueble_c_vialidad_principal": "Av Constitución Sur"},
        {"inmueble_n_extnum": "13"},
        {"inmueble_c_extalf": "A"},
        {"inmueble_n_extnum": None, "inmueble_n_intnum": "12"},
        {"inmueble_cv_loc": "0643"},
    ],
)
@pytest.mark.parametrize(("year", "x"), [(2025, 20), (2025, None), (2024, -1)])
def test_catalogue_conflict_blocks_imip_regardless_of_point(
    changes: Evidence, year: int, x: int | None
) -> None:
    rows = _run(_reports(), [_entry(year, x, **changes)], [_imip(20)])
    assert all(
        r[-5:] == (None, "unresolved", None, "identity_conflict", None) for r in rows
    )


@pytest.mark.parametrize(("year", "x"), [(2024, None), (2025, -1)])
def test_conflict_blocks_alternate_without_displacing_credible_original(
    year: int, x: int | None
) -> None:
    other = 2025 if year == 2024 else 2024
    entries = [_entry(other, 20), _entry(year, x, inmueble_n_extnum="13")]
    rows = _run(_reports(), entries, [])
    rejected, retained = rows if year == 2024 else rows[::-1]
    assert rejected[-5:] == (None, "unresolved", None, "identity_conflict", None)
    assert retained[-5:] == (
        _point(20),
        "retained",
        f"sep_{other}",
        "credible_original",
        0,
    )


def test_outside_imip_address_can_contradict_either_catalogue() -> None:
    reports = _reports(domicilio="Av Constitución Norte S/N")
    entries = [_entry(2025, 20)]
    rows = _run(reports, entries, [_imip(-100, direccion="Av Constitución Norte 13")])
    assert all(
        r[-5:] == (None, "unresolved", None, "identity_conflict", None) for r in rows
    )
    rows = _run(reports, entries, [_imip(-100, direccion=None)])
    assert rows[0]["location_reason"] == "alternate_catalogue"


def test_partial_catalogue_still_supplies_explicit_number_evidence() -> None:
    reports = _reports(domicilio="Av Constitución Norte S/N")
    entry = _entry(2024, None, c_nombre=None, inmueble_c_vialidad_principal=None)
    rows = _run(reports, [entry], [_imip(20, direccion="Av Constitución Norte 13")])
    assert all(r["location_reason"] == "identity_conflict" for r in rows)
    rows = _run(reports, [entry], [_imip(20)])
    assert all(r["location_source"] == IMIP for r in rows)


def test_settlement_change_is_possible_relocation() -> None:
    entries = [
        _entry(2024, None),
        _entry(2025, 20, inmueble_c_nom_asen="Colonia Jardín"),
    ]
    rows = _run(_reports(), entries, [_imip(20)])
    assert rows[0]["location_reason"] == "possible_relocation"
    assert rows[1]["location_status"] == "retained"


def test_missing_number_is_compatible_but_conflicting_candidates_are_not() -> None:
    reports = _reports(domicilio="Av. Constitución Norte S/N")
    entries = [_entry(2025, 20)]
    rows = _run(
        reports, entries, [_imip(20, direccion="Av Constitución Nte sin número")]
    )
    assert rows[0]["location_source"] == "sep_2025"
    rows = _run(reports, entries, [_imip(20, direccion="Av Constitución Nte 13")])
    assert all(r["location_reason"] == "identity_conflict" for r in rows)


def test_outside_imip_corrects_both_periods_without_changing_municipality() -> None:
    rows = _run(_reports(), [_entry(2024, -1)], [_imip(-1)])
    assert [r[-5:] for r in rows] == [
        (_point(-1), "corrected", IMIP, "exact_imip", 0),
        (_point(-1), "corrected", IMIP, "exact_imip", None),
    ]
    assert all(r["municipio"] == "037" for r in rows)


@pytest.mark.parametrize(
    ("candidates", "reason"),
    [
        ([_imip(-1, clave="B")], "outside_municipality"),
        ([_imip(-1), _imip(-2, source_record=72)], "ambiguous_imip"),
        ([_imip(-1, nombre="Another school")], "identity_conflict"),
    ],
)
def test_outside_imip_requires_a_unique_match(
    candidates: list[Evidence], reason: str
) -> None:
    rows = _run(_reports(), [_entry(2024, -1), _entry(2025, -1)], candidates)
    assert all(r[-5:] == (None, "unresolved", None, reason, None) for r in rows)


@pytest.mark.parametrize("missing", ["0", "NA", "S/N", "SN", "sin número", None, ""])
def test_omitted_type_and_empty_catalogue_number_parts(missing: str | None) -> None:
    reports = _reports(domicilio="CALLE LUNA NORTE")
    entries = [
        _entry(
            2025,
            20,
            inmueble_c_vialidad_principal="CALLE LUNA NORTE",
            inmueble_n_extnum="8651",
            inmueble_c_extalf=missing,
            inmueble_n_intnum="0",
            inmueble_c_intalf=missing,
        )
    ]
    rows = _run(reports, entries, [_imip(25, direccion="LUNA NTE. 8651")])
    assert [r["location_status"] for r in rows] == ["corrected", "retained"]
    assert all(r["location_source"] == "sep_2025" for r in rows)


def test_missing_type_in_report_cannot_reconcile_conflicting_types() -> None:
    reports = _reports(domicilio="CONSTITUCIÓN NORTE")
    rows = _run(
        reports, [_entry(2025, 20)], [_imip(20, direccion="Calle Constitución Norte")]
    )
    assert all(r["location_reason"] == "identity_conflict" for r in rows)


def test_catalogue_address_can_contradict_the_replacement_even_without_a_point() -> (
    None
):
    reports = _reports(domicilio="CALLE LUNA NORTE")
    entries = [_entry(2025, None, inmueble_c_vialidad_principal="LUNA NORTE")]
    rows = _run(reports, entries, [_imip(20, direccion="LUNA NORTE 13")])
    assert all(r["location_reason"] == "identity_conflict" for r in rows)
    rows = _run(reports, entries, [_imip(20, direccion="LUNA NORTE 12")])
    assert all(r["location_source"] == IMIP for r in rows)


def test_omitted_street_type_across_cycles_and_genuine_suffixes() -> None:
    reports = _reports(domicilio="CALLE SOL 12B INT 5A")
    reports[1]["domicilio"] = "SOL 12B INTERIOR 5A"
    entries = [
        _entry(
            2025,
            25,
            inmueble_c_vialidad_principal="Sol",
            inmueble_c_extalf="B",
            inmueble_n_intnum="5",
            inmueble_c_intalf="A",
        )
    ]
    rows = _run(reports, entries, [_imip(20, direccion="SOL 12B INT 5A")])
    assert [r["location_status"] for r in rows] == ["corrected", "retained"]


def test_numbered_street_is_distinctive() -> None:
    reports = _reports(domicilio="Calle 5")
    rows = _run(reports, [], [_imip(20, direccion="CALLE 5 NO. 12")])
    assert all(r["location_source"] == IMIP for r in rows)
    rows = _run(reports, [], [_imip(20, direccion="CALLE 6 NO. 12")])
    assert all(r["location_reason"] == "identity_conflict" for r in rows)
