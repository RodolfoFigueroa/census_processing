from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import TYPE_CHECKING
from zipfile import ZipFile

import geopandas as gpd
import numpy as np
import pytest
import rarfile
from shapely.affinity import translate
from shapely.geometry import MultiPolygon, Polygon, box

import dagster as dg
from census_processing.defs.assets.geometry.geometry_1990 import ageb as loader
from census_processing.defs.assets.geometry.geometry_1990 import scince
from census_processing.defs.assets.geometry.geometry_1990.ageb import (
    load_1990_ageb_geometries,
)
from census_processing.defs.assets.geometry.geometry_1990.scince import (
    INDEX_RECORD,
    Boundary,
    decode_map,
    decode_part,
    project_boundaries,
    statistical_agebs,
)
from census_processing.defs.assets.geometry.geometry_1990.zip import (
    load_geometry_zip,
)
from census_processing.defs.assets.scince.scince_1990 import scince_1990
from census_processing.ingestion.builder import build_assets
from census_processing.ingestion.historical import READERS
from census_processing.input_manifest import load_manifest
from tests.azure_helpers import FakeAzure

if TYPE_CHECKING:
    from pathlib import Path

PREFIX = "010010001"


def pnf(*labels: str) -> bytes:
    return b"".join(
        b"\x05" + label.encode("ascii") + b"\x08      42" * 71 for label in labels
    )


def boundary(key: str, polygon: Polygon) -> Boundary:
    return Boundary(key, MultiPolygon([polygon]))


def identity_projection(
    boundaries: list[Boundary],
    _source_epsg: int,
) -> list[MultiPolygon]:
    return [item.geometry for item in boundaries]


@dataclass
class Inputs:
    geometry_zip: Path
    scince_rar: Path
    map_path: Path
    extracted: list[Path]


@pytest.fixture
def inputs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Inputs:
    labels = ["001-0", "002-0", "003-0", "004-0", "005-A", "006-0", "008-0"]
    polygons = [
        box(500000 + i * 200, 2000000, 500100 + i * 200, 2000100)
        for i in range(len(labels))
    ]
    map_path = tmp_path / "source/SCINCE/10/10010001"
    map_path.parent.mkdir(parents=True)
    map_path.with_suffix(".PNF").write_bytes(pnf(*labels[:6], "007-0"))
    index = []
    drawing = []
    for position, (label, polygon) in enumerate(zip(labels, polygons, strict=True)):
        coords = np.array(polygon.exterior.coords).flatten()
        data = struct.pack("<2f", 4, 0) + coords.astype("<f4").tobytes()
        drawing.append(data.ljust(80, b"\0"))
        index.append(INDEX_RECORD.pack(5, label.encode(), position, 5, *polygon.bounds))
    map_path.with_suffix(".IDX").write_bytes(b"".join(index))
    map_path.with_suffix(".DIB").write_bytes(b"".join(drawing))

    # Four valid shared controls, an invalid shared ZIP polygon, and a ZIP-only ID.
    invalid = Polygon([(0, 0), (2, 2), (0, 2), (2, 0), (0, 0)])
    primary = gpd.GeoDataFrame(
        {
            "CVE_ENT": [1] * 6,
            "CVE_MUN": [1] * 6,
            "CVE_LOC": [1] * 6,
            "CVE_AGEB": ["0010", "0020", "0030", "0040", "0060", "0090"],
        },
        geometry=[translate(polygon, xoff=10, yoff=-15) for polygon in polygons[:4]]
        + [invalid, box(0, 0, 1, 1)],
        crs=6372,
    )
    shp_dir = tmp_path / "shapefile"
    shp_dir.mkdir()
    primary.to_file(shp_dir / "AGEB's_90_aj.shp", index=False)
    geometry_zip = tmp_path / "primary" / "boundaries.zip"
    geometry_zip.parent.mkdir()
    with ZipFile(geometry_zip, "w") as archive:
        for path in shp_dir.iterdir():
            archive.write(path, f"AGEBs 90_TecMonty_aj/{path.name}")
    scince_rar = tmp_path / "fallback" / "maps.rar"
    scince_rar.parent.mkdir()
    with ZipFile(scince_rar, "w") as archive:
        for path in map_path.parent.iterdir():
            archive.write(path, path.relative_to(tmp_path / "source"))
    extracted: list[Path] = []

    def extract(source: Path, destination: Path) -> None:
        extracted.append(destination)
        with ZipFile(source) as archive:
            archive.extractall(destination)

    monkeypatch.setattr(scince, "extract_geometry_archive", extract)
    monkeypatch.setattr(loader, "project_boundaries", identity_projection)
    return Inputs(geometry_zip, scince_rar, map_path, extracted)


def test_zip_loader_is_independent_of_scince(inputs: Inputs) -> None:
    primary = load_geometry_zip(inputs.geometry_zip)
    assert primary.index.name == "cvegeo"
    assert primary.columns.tolist() == ["geometry"]
    assert len(primary) == 6
    assert primary.crs is not None
    assert primary.crs.to_epsg() == 6372
    assert not primary.loc[PREFIX + "0060"].geometry.is_valid
    assert inputs.extracted == []


def test_combined_geometry_preserves_zip_rows_and_aligns_missing_agebs(
    inputs: Inputs,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    primary = load_geometry_zip(inputs.geometry_zip)
    monkeypatch.setattr(rarfile, "RarFile", ZipFile)
    files = [
        file
        for file in load_manifest()
        if file.edition == "1990" and file.dataset in {"geometry_ageb", "scince"}
    ]
    azure = FakeAzure(
        {
            "input/1990/AGEBs 90_TecMonty_aj.zip": inputs.geometry_zip.read_bytes(),
            "input/1990/SCINCE1990.rar": inputs.scince_rar.read_bytes(),
        }
    )
    run = dg.materialize(
        build_assets(files, READERS, project_root=tmp_path),
        resources={"azure_blob_storage": azure, "postgres_manager": dg.mem_io_manager},
    )
    assert sorted(azure.downloads) == sorted(azure.blobs)
    statistics = run.output_for_node(scince_1990.node_def.name)
    assert statistics.cvegeo.tolist() == [
        PREFIX + suffix
        for suffix in ("0010", "0020", "0030", "0040", "005A", "0060", "0070")
    ]
    output = run.output_for_node(load_1990_ageb_geometries.op.name)
    assert isinstance(output, gpd.GeoDataFrame)
    result = output.set_index("cvegeo")
    assert set(result.index) == {
        PREFIX + suffix
        for suffix in ("0010", "0020", "0030", "0040", "005A", "0060", "0070", "0090")
    }
    assert result.loc[primary.index].geometry.to_wkb().equals(primary.geometry.to_wkb())
    fallback = result.geometry.loc[PREFIX + "005A"]
    assert isinstance(fallback, MultiPolygon)
    assert fallback.equals(box(500810, 1999985, 500910, 2000085))
    assert result.loc[PREFIX + "0070", "geometry"] is None
    assert all(not path.exists() for path in inputs.extracted)


def test_combined_geometry_requires_zip(inputs: Inputs) -> None:
    inputs.geometry_zip.unlink()
    with pytest.raises(RuntimeError, match=r"boundaries\.zip"):
        load_1990_ageb_geometries(inputs.geometry_zip, inputs.scince_rar)


def test_combined_geometry_requires_scince(inputs: Inputs) -> None:
    inputs.scince_rar.unlink()
    with pytest.raises(FileNotFoundError, match=r"maps\.rar"):
        load_1990_ageb_geometries(inputs.geometry_zip, inputs.scince_rar)


def test_scince_loading_is_independent_of_zip(inputs: Inputs) -> None:
    with scince.open_scince_maps(inputs.scince_rar) as maps:
        assert len(maps) == 1
        path, ids = maps[0]
        assert path.exists()
        assert ids == {
            PREFIX + suffix
            for suffix in ("0010", "0020", "0030", "0040", "005A", "0060", "0070")
        }
        boundaries = scince.load_locality_boundaries(path)
        by_id = {item.cvegeo: item.geometry for item in boundaries}
        assert PREFIX + "0080" in by_id
        assert PREFIX + "0070" not in by_id
        assert by_id[PREFIX + "005A"].equals(box(500800, 2000000, 500900, 2000100))
    assert inputs.extracted
    assert all(not path.exists() for path in inputs.extracted)


def test_scince_context_cleans_up_on_consumer_failure(inputs: Inputs) -> None:
    msg = "Consumer failed"
    with (
        pytest.raises(RuntimeError, match="Consumer failed"),
        scince.open_scince_maps(inputs.scince_rar),
    ):
        raise RuntimeError(msg)
    assert inputs.extracted
    assert all(not path.exists() for path in inputs.extracted)


def test_candidate_selection_and_unavailable_transformations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    controls = [boundary(PREFIX + "0010", box(0, 0, 100, 100))]
    reference = gpd.GeoSeries([box(10, 0, 110, 100)], crs=6372)

    def project(
        boundaries: list[Boundary],
        epsg: int,
    ) -> list[MultiPolygon]:
        if epsg == 26711:
            msg = "No supported transformation"
            raise ValueError(msg)
        shapes = identity_projection(boundaries, epsg)
        if epsg in (26714, 4487):
            shapes = [translate(shape, xoff=10) for shape in shapes]
        return shapes

    monkeypatch.setattr(loader, "project_boundaries", project)
    candidate = loader._choose_candidate(controls, reference)
    assert candidate is not None
    assert candidate.source_epsg == 26714

    def unavailable(*_args: object) -> None:
        msg = "No supported transformation"
        raise ValueError(msg)

    monkeypatch.setattr(loader, "project_boundaries", unavailable)
    candidate = loader._choose_candidate(controls, reference)
    assert candidate is None


def test_statistical_ids_keep_alphanumeric_suffix() -> None:
    assert statistical_agebs(pnf("000-0", "005-A"), PREFIX) == {PREFIX + "005A"}


def test_decode_and_project_return_only_geometries(inputs: Inputs) -> None:
    index = inputs.map_path.with_suffix(".IDX").read_bytes() + b"x"
    drawing = inputs.map_path.with_suffix(".DIB").read_bytes()
    boundaries = decode_map(index, drawing, PREFIX)
    assert [item.cvegeo for item in boundaries] == [
        PREFIX + suffix
        for suffix in ("0010", "0020", "0030", "0040", "005A", "0060", "0080")
    ]
    for position, item in enumerate(boundaries):
        assert item.geometry.equals(
            box(500000 + position * 200, 2000000, 500100 + position * 200, 2000100)
        )
    projected = project_boundaries(boundaries, 26714)
    assert isinstance(projected, list)
    assert len(projected) == len(boundaries)
    assert all(
        isinstance(shape, MultiPolygon) and shape.is_valid for shape in projected
    )
    expected = gpd.GeoSeries([item.geometry for item in boundaries], crs=26714).to_crs(
        6372
    )
    assert all(
        shape.equals_exact(reference, tolerance=0.001)
        for shape, reference in zip(projected, expected, strict=True)
    )


@pytest.mark.parametrize(
    ("drawing", "count"),
    [
        (b"", 5),
        (struct.pack("<2f", 4, 0) + bytes(16), 2),
        (struct.pack("<2f", 4, 1) + bytes(24), 3),
        (struct.pack("<2f", 3, 0) + bytes(24), 3),
        (struct.pack("<8f", 4, 0, float("nan"), 0, 1, 0, 1, 1), 3),
        (struct.pack("<8f", 4, 0, 0, 0, 1, 0, 2, 0), 3),
    ],
)
def test_unusable_drawing_parts_are_skipped(drawing: bytes, count: int) -> None:
    assert decode_part(drawing, 0, count) == []


def test_decoding_still_normalizes_closes_repairs_and_merges() -> None:
    # Open, self-intersecting ring with signed X coordinates.
    points = np.array([[-1, 0], [-3, 2], [-1, 2], [-3, 0]], dtype="<f4")
    drawing = struct.pack("<2f", 4, 0) + points.tobytes()
    # Repeated parts and inaccurate IDX bounds must not change the polygon.
    record = INDEX_RECORD.pack(5, b"005-A", 0, 4, 0, 0, 0, 0)
    boundaries = decode_map(record * 2, drawing, PREFIX)
    assert len(boundaries) == 1
    geometry = boundaries[0].geometry
    assert geometry.is_valid
    assert geometry.bounds == (1, 0, 3, 2)
    assert geometry.area == 2
    assert len(geometry.geoms) == 2
