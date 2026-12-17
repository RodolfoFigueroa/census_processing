{{ config(indexes=spatial_index()) }}

select
    cvegeo,
    cvevial,
    cveseg,
    cveft,
    nomvial,
    tipovial,
    cvevial1,
    cveseg1,
    cveref1,
    tipovr1,
    nomref1,
    cvevial2,
    cveseg2,
    cveref2,
    tipovr2,
    nomref2,
    cvevial3,
    cveseg3,
    cveref3,
    tipovr3,
    nomref3,
    geometry
from {{ source("census_staging", "mg_2020_fm_prepared") }}
