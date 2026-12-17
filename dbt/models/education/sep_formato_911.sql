{{ config(indexes=spatial_index()) }}

-- Pre-hook correction validation and post-hook municipal warnings.
-- depends_on: {{ source("census_staging", "location_corrections_prepared") }}
-- depends_on: {{ ref("geometry_2020_mun") }}

with selected as (
    {{ sep_classroom_reports() }}
)
select
    r.*,
    case when d.periodo is null then c.geometry else d.geometry end as geometry,
    coalesce(d.location_status, 'unassessed') as location_status,
    case when d.periodo is null and c.geometry is not null then 'sep_' || c.catalogue_year
        else d.location_source end as location_source,
    case
        when d.periodo is not null then d.location_reason
        when c.cv_cct is null then 'missing_entry'
        when c.geometry is null then 'unusable_point'
        else 'outside_assessment_scope'
    end as location_reason,
    case when d.periodo is null and c.geometry is not null then cast(0 as double precision)
        else d.location_displacement_m end as location_displacement_m
from selected as r
left join {{ source("census_staging", "sep_location_decisions_prepared") }} as d
    using (periodo, clavecct, nivel, turno)
left join {{ source("census_staging", "sep_centros_trabajo_prepared") }} as c
    on c.cv_cct = r.clavecct and c.catalogue_year = {{ sep_catalogue_year("r.periodo") }}
