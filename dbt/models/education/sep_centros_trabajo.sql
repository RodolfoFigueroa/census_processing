{{ config(indexes=spatial_index()) }}

with reported_centres as (
    {# A centre can report more than one shift in a single school year. #}
    select distinct
        case periodo
            when 'I2425' then 2024
            when 'I2526' then 2025
        end as catalogue_year,
        clavecct
    from {{ ref("sep_formato_911") }}
)

select c.*
from {{ source("census_staging", "sep_centros_trabajo_prepared") }} as c
left join reported_centres as r
    on r.catalogue_year = c.catalogue_year and r.clavecct = c.cv_cct
where c.tiponivelsub_c_servicion2 in {{ sep_education_levels() }}
   or r.clavecct is not null
