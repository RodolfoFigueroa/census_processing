{{ config(severity="warn") }}

select periodo, clavecct, nivel, turno, insc_t, ins_t
from {{ ref("sep_formato_911") }}
where insc_t is distinct from ins_t
