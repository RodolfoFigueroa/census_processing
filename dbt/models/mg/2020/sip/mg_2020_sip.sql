{{ config(indexes=spatial_index(extra_indexes=[{"columns": ["cvegeo"], "type": "btree"}])) }}

select
    cvegeo,
    condicion,
    geografico,
    nomserv,
    tipo,
    cve_serv,
    ambito,
    geometry
from {{ source("census_staging", "mg_2020_sip_prepared") }}
