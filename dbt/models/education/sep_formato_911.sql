select *
from {{ source("census_staging", "sep_formato_911_prepared") }}
where nivel in {{ sep_education_levels() }}
