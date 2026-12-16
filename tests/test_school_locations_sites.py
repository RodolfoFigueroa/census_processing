"""Offline checks of the exposed set, sampling frame and whole-site reserve."""

from pathlib import Path
from zipfile import ZipFile

import geopandas as gpd
import pandas as pd
from pandas.testing import assert_frame_equal

from census_processing.school_locations.denue import (
    ARCHIVES,
    exact_problems,
    identifiers,
    read_sector,
    unique_exact,
)
from census_processing.school_locations.sites import assignments

MAY = "2025_05"


def _sector(*names: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "edition": MAY,
            "id": range(len(names)),
            "nom_estab": names,
            "codigo_act": "611121",
            "longitud": -106.485,
            "latitud": 31.7465,
        }
    )


def _inventory(*ccts: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "periodo": "I2526",
            "clavecct": ccts,
            "nivel": "PRIMARIA",
            "turno": "1",
            "control": "PÚBLICO",
            "localidad": "0001",
            "domicilio": "",
            "n_cct": "",
            "longitud": "-106.485000",
            "latitud": "31.746500",
            "position": "cluster",
        }
    )


def test_raw_sector_by_codes_even_if_clee_disagrees(tmp_path: Path) -> None:
    archive = tmp_path / ARCHIVES[MAY]
    archive.parent.mkdir()
    frame = gpd.GeoDataFrame(
        {
            "CVE_ENT": ["08", "08", "28"],
            "CVE_MUN": ["037", "028", "037"],
            "CLEE": ["08028", "08037", "08037"],
            "ID": [1, 2, 3],
        },
        geometry=gpd.points_from_xy([-106] * 3, [31] * 3),
        crs=4326,
    )
    frame.to_file(tmp_path / "sector.shp")
    with ZipFile(archive, "w") as output:
        for source in tmp_path.glob("sector.*"):
            output.write(source, f"nested/{source.name}")
    selected = read_sector(tmp_path, MAY)
    assert selected[["id", "clee", "edition"]].to_numpy().tolist() == [
        [1, "08028", MAY]
    ]


def test_exact_occurrences_and_compatibility_per_edition() -> None:
    may = _sector(
        "escuela cc08abc0001a",
        "08ABC0002A 08ABC0002A",
        "08ABC0003A",
        "08ABC0003A",
        "08ABC0004A 08ABC0005A",
        "08ABC0006A",
        "08ABC0007A",
        "08ABC0008A",
        "08AB00099A",
    )
    may.loc[4:, "codigo_act"] = ["611111", "611132", "611141", "611171", "611172"]
    assert len(identifiers(may)) == 10
    november = may.assign(edition="2024_11")
    leads = unique_exact(pd.concat([may, november]))
    assert leads.groupby("edition").size().to_dict() == {MAY: 5, "2024_11": 5}
    assert leads.loc[leads.edition.eq(MAY)].set_index("clavecct")[
        "nivel"
    ].to_dict() == {
        "08ABC0001A": "PRIMARIA",
        "08ABC0004A": "PREESCOLAR",
        "08ABC0005A": "PREESCOLAR",
        "08ABC0006A": "SECUNDARIA",
        "08ABC0007A": "SECUNDARIA",
    }
    reports = _inventory("08ABC0001A", "08ABC0002A", "08ABC0004A", "08ABC0006A")
    reports.loc[0, ["position", "periodo"]] = ["missing", "I2425"]
    reports.loc[3, ["position", "nivel"]] = ["other", "SECUNDARIA"]
    assert exact_problems(reports, may) == {"I2425": {"08ABC0001A"}, "I2526": set()}


def test_prior_exposure_propagates_transitively() -> None:
    reports = _inventory(
        "08ABC0001A", "08ABC0002A", "08ABC0003A", "08KTV0324E", "08ABC0005A"
    )
    reports.loc[:1, "domicilio"] = ["Calle Río", "CALLE RIO."]
    reports.loc[1:2, "n_cct"] = "Campus"
    reports.loc[2, "periodo"] = "I2425"
    may = _sector("08ABC0001A", "08KTV0324E 08ABC0005A")
    may.loc[1, "codigo_act"] = "611171"
    sample = assignments(reports, may)
    assert sample["exact_replay"].sum() == sample["named_example"].sum() == 1
    assert sample["split"].eq("exposed").all()
    assert sample["site"].nunique() == 2


def test_reserve_spans_cycles_shifts_and_related_ccts_without_placeholder_links() -> (
    None
):
    reports = _inventory(*(f"08ABC{i:04d}A" for i in range(10)))
    reports.loc[:1, ["position", "longitud", "latitud"]] = ["other", "-106.4", "31.65"]
    reports.loc[1, ["turno", "periodo"]] = ["2", "I2425"]
    reports.loc[2, "localidad"] = "0613"
    reports = pd.concat([reports, reports.iloc[[0]].assign(turno="2", periodo="I2425")])
    may = _sector("08ABC0003A", "08ABC0004A")
    may["codigo_act"] = "611172"
    sample = assignments(reports, may)
    assert_frame_equal(sample, assignments(reports.iloc[::-1], may.iloc[::-1]))
    assert len(sample) == len(reports)
    assert set(sample["split"]) == {"development", "reserved"}
    assert sample["site"].nunique() == 9
    assert sample.groupby("site")["split"].nunique().max() == 1
    shared = sample.loc[sample["position"].eq("other")]
    assert len(shared) == 3
    assert shared["site"].eq("08ABC0000A").all()
    assert shared["split"].eq("reserved").all()
    assert sample.loc[sample["localidad"].eq("0613"), "split"].item() == "reserved"
