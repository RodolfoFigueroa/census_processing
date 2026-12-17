"""Dagster staging and batch reads for the internal Juárez reconciliation workflow."""

import json
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple

import geopandas as gpd
import pandas as pd
from cfc_dagster_utils.resources import PostgresResource
from jinja2 import Environment, StrictUndefined, select_autoescape
from sqlalchemy import MetaData, Table
from sqlalchemy.schema import SetTableComment

import dagster as dg
from census_processing.defs.assets.education.reconciliation import (
    addresses,
    denue_sites,
    diagnostics,
    evidence,
    identity,
)
from census_processing.defs.assets.education.reconciliation.denue import (
    DENUE_SQL,
    denue_candidates,
)
from census_processing.defs.assets.education.reconciliation.selection import (
    require_crs,
    require_keys,
    select_locations,
    validate_decisions,
)
from census_processing.readers.formato_911 import KEY

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection

# Keep the same nullable flags as sep_classroom_reports() in dbt.
REPORT_SQL = """
    with reports as (
        select *, insc_t > 0 and aula_u_t = 0 as enrollment_without_classrooms
        from staging.sep_formato_911_prepared
        where left(cve_loc, 5) = '08037'
            and periodo in ('I2425', 'I2526')
            and nivel in ('PREESCOLAR', 'PRIMARIA', 'SECUNDARIA')
    )
    select *, enrollment_without_classrooms
            and nullif(subnivel, '') in (
                'PREESCOLAR CONAFE', 'PRIMARIA CONAFE', 'SECUNDARIA CONAFE'
            )
            and gpos_t = 1 and aula_aexi = 0 as conafe_zero_classrooms,
        aula_u_t is null as classroom_count_missing
    from reports
"""


def _read_points(
    connection: "Connection", sql: str, ccts: str | None = None
) -> gpd.GeoDataFrame:
    """Keep nullable source geometry, including observations with unusable points."""
    frame = gpd.read_postgis(
        sql, connection, geom_col="geometry", params={"ccts": ccts} if ccts else None
    )
    # PostGIS cannot supply an EWKB SRID when every observation lacks a point.
    if (
        isinstance(frame, gpd.GeoDataFrame)
        and frame.active_geometry_name == "geometry"
        and frame.crs is None
        and frame.geometry.isna().all()
    ):
        frame = frame.set_crs(6372)
    require_crs(frame)
    return frame


def load_inputs(
    connection: "Connection",
) -> tuple[pd.DataFrame, gpd.GeoDataFrame, gpd.GeoDataFrame]:
    """Load the complete scoped inventory before looking up observations.

    Reports require text KEY and cve_loc, plus a non-null classroom_count_missing.
    Names, address, sublevel, counts and other flags can be null.
    SEP keys are (integer catalogue_year, text cv_cct), IMIP keys are
    (text edition, text layer, integer source_record). Both are unique,
    non-null and carry nullable labels and EPSG:6372 geometry.
    """
    reports = pd.read_sql(REPORT_SQL, connection)
    require_keys(
        reports,
        KEY,
        [
            "cve_loc",
            "n_cct",
            "n_turno",
            "domicilio",
            "subnivel",
            "insc_t",
            "aula_u_t",
            "aula_aexi",
            "gpos_t",
            "enrollment_without_classrooms",
            "conafe_zero_classrooms",
            "classroom_count_missing",
        ],
    )
    if reports[["cve_loc", "classroom_count_missing"]].isna().any().any():
        msg = "Missing report locality or classroom availability flag"
        raise ValueError(msg)

    ccts = json.dumps(reports["clavecct"].unique().tolist())
    catalogue = _read_points(
        connection,
        """select * from staging.sep_centros_trabajo_prepared
           where cv_cct in (select jsonb_array_elements_text(%(ccts)s::jsonb))
             and catalogue_year in (2024, 2025)""",
        ccts,
    )
    require_keys(
        catalogue,
        ["catalogue_year", "cv_cct"],
        ["c_nombre", "tiponivelsub_c_servicion2", "geometry"],
        integer_key="catalogue_year",
    )
    imip = _read_points(
        connection,
        """select * from staging.imip_prepared
           where clave in (select jsonb_array_elements_text(%(ccts)s::jsonb))""",
        ccts,
    )
    require_keys(
        imip,
        ["edition", "layer", "source_record"],
        ["clave", "nivel", "turno", "nombre", "direccion", "geometry"],
        integer_key="source_record",
    )
    return reports, catalogue, imip


def load_directory(connection: "Connection") -> gpd.GeoDataFrame:
    """Juárez by text edition and integer id, with nullable EPSG:6372 points."""
    directory = _read_points(connection, DENUE_SQL)
    require_keys(
        directory,
        ["edition", "id"],
        ["codigo_act", "nom_estab", "raz_social"],
        integer_key="id",
    )
    return directory


def load_distances(
    connection: "Connection", candidates: gpd.GeoDataFrame
) -> gpd.GeoDataFrame:
    """Attach metres to every usable candidate_id for the same report KEY.

    Use screened EPSG:6372 points only. Row numbers identify the input positions
    in this batch, irrespective of a non-unique pandas index. Keep missing
    distances unknown and each observation distinct, even at repeated positions.
    """
    require_crs(candidates)
    require_keys(candidates, [*KEY, "candidate_id"], ["geometry"])
    points = candidates.geometry
    batch = pd.DataFrame(
        {
            "i": range(len(points)),
            "report_id": candidates.groupby(KEY, sort=False).ngroup(),
            "x": points.x,
            "y": points.y,
        }
    ).dropna()
    pairs = pd.read_sql(
        """with points as materialized (
               select i, report_id, ST_SetSRID(ST_MakePoint(x, y), 6372) as geom
               from jsonb_to_recordset(%(points)s::jsonb)
                   as p(i int, report_id int, x float8, y float8)
           )
           select a.i, b.i as j, ST_Distance(a.geom, b.geom) as distance_m
           from points a join points b using (report_id) where a.i < b.i""",
        connection,
        params={"points": json.dumps(batch.to_dict("records"))},
    )
    ids = candidates["candidate_id"].tolist()
    distances = [{} for _ in ids]
    for i in batch["i"]:
        distances[i][ids[i]] = 0.0
    for i, j, distance in pairs.itertuples(index=False, name=None):
        distances[i][ids[j]] = distances[j][ids[i]] = distance
    result = candidates.copy()
    result["distances_m"] = pd.Series(distances, index=result.index, dtype=object)
    return result


# A position can represent multiple reports, shifts and observations. Keep all
# covers here, including edges and other localities. Only a point outside every
# polygon needs the additional search for individual faces within 100 metres.
BLOCK_SQL = """
    with points as materialized (
        select x, y, ST_SetSRID(ST_MakePoint(x, y), 6372) as geom
        from jsonb_to_recordset(%(points)s::jsonb) as p(x float8, y float8)
    ), positions as materialized (
        select p.*, ST_Covers(m.geometry, p.geom) as inside_municipality,
            ST_Distance(m.geometry, p.geom) as boundary_distance_m
        from points p
        left join public.geometry_2020_mun m on m.cvegeo = '08037'
    ), covered as materialized (
        select p.x, p.y, p.geom, b.cvegeo, b.geometry,
            ST_Contains(b.geometry, p.geom) as interior
        from points p
        join public.geometry_2020_mza b on ST_Covers(b.geometry, p.geom)
    ), blocks as (
        select x, y, cvegeo, 'covered' as relation, interior,
            0::float8 as distance_m, null::integer[] as face_ids
        from covered
        union all
        select distinct p.x, p.y, b.cvegeo,
            case when ST_Touches(p.geometry, b.geometry) then 'adjacent'
                 else 'across_street' end, false,
            ST_Distance(b.geometry, p.geom), null::integer[]
        from covered p
        join public.geometry_2020_mza b on ST_DWithin(p.geometry, b.geometry, 10)
            and (not ST_Intersects(p.geometry, b.geometry)
                or ST_Touches(p.geometry, b.geometry))
        union all
        select p.x, p.y, b.cvegeo, 'nearby', false,
            ST_Distance(b.geometry, p.geom), null::integer[]
        from points p
        join public.geometry_2020_mza b on ST_DWithin(b.geometry, p.geom, 10)
        where not ST_Covers(b.geometry, p.geom)
        union all
        select p.x, p.y, f.cvegeo, 'face', false,
            min(ST_Distance(f.geometry, p.geom)), array_agg(f.cveft)
        from points p
        join public.mg_2020_fm f on ST_DWithin(f.geometry, p.geom, 100)
        where not exists (select from covered c where c.x = p.x and c.y = p.y)
        group by p.x, p.y, f.cvegeo
    )
    select x, y, inside_municipality, boundary_distance_m,
        cvegeo, relation, interior, distance_m, face_ids
    from positions left join blocks using (x, y)
    order by x, y, cvegeo, relation
"""


def load_spatial_facts(
    connection: "Connection", candidates: gpd.GeoDataFrame
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Read polygon relations, faces and SIP rows independently for screened points."""
    require_crs(candidates)
    points = candidates.geometry.dropna()
    positions = pd.DataFrame({"x": points.x, "y": points.y}).drop_duplicates()
    blocks = pd.read_sql(
        BLOCK_SQL,
        connection,
        params={"points": json.dumps(positions.to_dict("records"))},
    )
    keys = blocks["cvegeo"].dropna()
    params = {"keys": json.dumps(keys[keys.str.len() == 16].unique().tolist())}
    faces = pd.read_sql(
        """select cvegeo, cveft, nomvial, tipovial,
                nomref1, tipovr1, nomref2, tipovr2, nomref3, tipovr3
           from public.mg_2020_fm
           where cvegeo in (select jsonb_array_elements_text(%(keys)s::jsonb))
           order by cvegeo, cveft""",
        connection,
        params=params,
    )
    # cve_serv is not unique. Read each source row once, even when several
    # candidates share a block and when observations have identical labels.
    schools = pd.read_sql(
        """select cvegeo, cve_serv, tipo, nomserv, geografico, condicion
           from public.mg_2020_sip
           where cvegeo in (select jsonb_array_elements_text(%(keys)s::jsonb))
             and geografico = 'Escuela' and condicion = 'En Operación'
           order by cvegeo, tipo, nomserv, cve_serv""",
        connection,
        params=params,
    )
    return blocks, faces, schools


def _input_identity(connection: "Connection") -> str:
    """Fingerprint the same database snapshot that supplies the candidate facts."""
    path = (
        Path(__file__).resolve().parents[5]
        / "dbt/macros/sep_reconciliation_identity.sql"
    )
    env = Environment(undefined=StrictUndefined, autoescape=select_autoescape(["html"]))
    sql = env.from_string(
        path.read_text() + "{{ sep_reconciliation_identity() }}"
    ).render()
    return connection.exec_driver_sql(sql).scalar_one()


class _Inputs(NamedTuple):
    reports: pd.DataFrame
    catalogue: gpd.GeoDataFrame
    imip: gpd.GeoDataFrame
    directory: gpd.GeoDataFrame
    corrections: gpd.GeoDataFrame


def _evaluate(
    connection: "Connection",
    inputs: _Inputs,
    settings: dict,
) -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame]:
    """Evaluate both cycles, retaining evidence keyed by KEY + candidate_id."""
    reports, catalogue, imip, directory, corrections = inputs
    observations = pd.concat(
        [
            identity.counterparts(reports, catalogue, imip),
            denue_candidates(reports, directory),
        ],
        ignore_index=True,
    )
    candidates = addresses.screen_points(
        gpd.GeoDataFrame(observations, geometry="geometry"),
        min_ccts=settings["min_ccts"],
        min_addresses=settings["min_addresses"],
    )
    facts = load_spatial_facts(connection, candidates)
    sites = evidence.site_evidence(candidates, *facts)
    resolved = denue_sites.resolve_sites(load_distances(connection, sites))
    return select_locations(reports, resolved, corrections)


def _coverage(decisions: gpd.GeoDataFrame, observations: gpd.GeoDataFrame) -> dict:
    """One denominator per cycle, including decisions without any observation."""
    linked = observations.loc[observations["credible"], KEY].drop_duplicates()
    coverage = {}
    for period in identity.CATALOGUE_YEAR:
        group = decisions.loc[decisions["periodo"].eq(period)]
        total = len(group)
        matched = int(linked["periodo"].eq(period).sum())
        located = int(group.geometry.notna().sum())
        coverage[period] = {
            "reports": total,
            "correspondence": matched,
            "correspondence_rate": matched / total if total else None,
            "location": located,
            "location_rate": located / total if total else None,
        }
    return coverage


_TABLE = "sep_location_decisions_prepared"


class _DecisionManager(dg.IOManager):
    """Replace only current decisions and their identity in one transaction."""

    def handle_output(self, context: dg.OutputContext, obj: gpd.GeoDataFrame) -> None:
        table = Table(
            _TABLE, MetaData(), schema="staging", comment=obj.attrs["input_identity"]
        )
        with context.resources.postgres_resource.begin() as connection:
            connection.exec_driver_sql("""
                create table if not exists staging.sep_location_decisions_prepared (
                    periodo text, clavecct text, nivel text, turno text,
                    geometry geometry(Point, 6372), location_status text not null,
                    location_source text, location_reason text not null,
                    location_displacement_m double precision,
                    primary key (periodo, clavecct, nivel, turno)
                )
            """)
            connection.exec_driver_sql(
                "lock table staging.sep_location_decisions_prepared in exclusive mode"
            )
            connection.exec_driver_sql(
                "delete from staging.sep_location_decisions_prepared"
            )
            if not obj.empty:
                records = obj.to_wkb()
                connection.exec_driver_sql(
                    """
                    insert into staging.sep_location_decisions_prepared
                    (periodo, clavecct, nivel, turno, geometry, location_status,
                     location_source, location_reason, location_displacement_m)
                    values (%(periodo)s, %(clavecct)s, %(nivel)s, %(turno)s,
                            ST_GeomFromWKB(%(geometry)s, 6372), %(location_status)s,
                            %(location_source)s, %(location_reason)s,
                            %(location_displacement_m)s)
                """,
                    records.astype(object)
                    .where(records.notna(), None)
                    .to_dict("records"),
                )
            connection.execute(SetTableComment(table))

    def load_input(self, context: dg.InputContext) -> None:
        raise NotImplementedError


@dg.io_manager(required_resource_keys={"postgres_resource"})
def decision_manager() -> _DecisionManager:
    return _DecisionManager()


class VerificationConfig(dg.Config):
    """Optionally write a new temporary JSONL file, filtered only at export."""

    diagnostics_path: str | None = None
    diagnostics_cct: str | None = None


@dg.asset(
    key=["staging", "education", "location_decisions"],
    group_name="staging/education",
    deps=[
        dg.AssetKey.from_user_string(key)
        for key in (
            "staging/education/formato_911",
            "staging/education/centros_trabajo",
            "staging/education/imip",
            "staging/education/location_corrections",
            "geometry/2020/mun",
            "geometry/2020/mza",
            "mg/2020/fm",
            "mg/2020/sip",
            "denue/2024_11",
            "denue/2025_05",
        )
    ],
    io_manager_key="decision_manager",
    metadata={"schema": "staging", "table": _TABLE},
)
def sep_location_decisions_prepared(
    context: dg.AssetExecutionContext,
    config: VerificationConfig,
    postgres_resource: PostgresResource,
) -> gpd.GeoDataFrame:
    """Reconcile every Juárez report, including unresolved shifts, in both cycles."""
    with postgres_resource.connect() as connection:
        connection.execution_options(isolation_level="REPEATABLE READ")
        fingerprint = _input_identity(connection)
        settings = json.loads(fingerprint)
        reports, catalogue, imip = load_inputs(connection)
        directory = load_directory(connection)
        corrections = _read_points(
            connection,
            """
            select c.*, ST_Covers(m.geometry, c.geometry) as inside_municipality
            from staging.location_corrections_prepared c
            left join public.geometry_2020_mun m on m.cvegeo = '08037'
        """,
        )
        decisions, observations = _evaluate(
            connection,
            _Inputs(reports, catalogue, imip, directory, corrections),
            settings,
        )
    validate_decisions(reports, decisions)
    decisions.attrs["input_identity"] = fingerprint
    context.add_output_metadata(
        {
            "input_identity": dg.MetadataValue.json(settings),
            "coverage": dg.MetadataValue.json(_coverage(decisions, observations)),
        }
    )
    if config.diagnostics_path is not None:
        rows = diagnostics.records(
            reports, decisions, observations, cct=config.diagnostics_cct
        )
        with Path(config.diagnostics_path).open("x", encoding="utf-8") as export:
            export.writelines(
                json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n"
                for row in rows
            )
    return decisions.sort_values(KEY, ignore_index=True)
