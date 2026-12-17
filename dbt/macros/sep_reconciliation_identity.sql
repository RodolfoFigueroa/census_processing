{# Rendered by both the Dagster asset and the dbt publication guard.
   Bump the rule version when changing reconciliation policy. PostgreSQL
   record output includes the full EWKB (including SRID) for geometries. #}
{% macro sep_reconciliation_identity() %}
    with reports as materialized (
        select * from staging.sep_formato_911_prepared
        where left(cve_loc, 5) = '08037' and periodo in ('I2425', 'I2526')
            and nivel in ('PREESCOLAR', 'PRIMARIA', 'SECUNDARIA')
    ), catalogue as materialized (
        select * from staging.sep_centros_trabajo_prepared
        where cv_cct in (select clavecct from reports) and catalogue_year in (2024, 2025)
    ), imip as materialized (
        select * from staging.imip_prepared where clave in (select clavecct from reports)
    ), corrections as (
        select * from staging.location_corrections_prepared
    ), municipality as (
        select * from public.geometry_2020_mun where cvegeo = '08037'
    ), directory as materialized (
        {% for edition in ['2024_11', '2025_05'] %}
            select '{{ edition }}' as edition, * from public.denue_{{ edition }}
            where cve_ent = '08' and cve_mun = '037' and codigo_act between 611110 and 611179
            {% if not loop.last %} union all {% endif %}
        {% endfor %}
    ), points as materialized (
        select geometry from catalogue
        union select geometry from imip
        union select geometry from directory
    ), nearby as materialized (
        select distinct b.cvegeo, b.geometry
        from points p join public.geometry_2020_mza b on ST_DWithin(b.geometry, p.geometry, 10)
    ), blocks as materialized (
        -- Adjacent blocks can extend beyond the point buffer, even across a boundary.
        select b.* from public.geometry_2020_mza b
        join (select distinct b2.cvegeo from nearby n
              join public.geometry_2020_mza b2 on ST_DWithin(n.geometry, b2.geometry, 10)) k
        using (cvegeo)
    ), block_keys as materialized (
        select cvegeo from blocks
        union select f.cvegeo from points p
            join public.mg_2020_fm f on ST_DWithin(f.geometry, p.geometry, 100)
    ), faces as (
        select * from public.mg_2020_fm where cvegeo in (select cvegeo from block_keys)
    ), schools as (
        select * from public.mg_2020_sip where cvegeo in (select cvegeo from block_keys)
            and geografico = 'Escuela' and condicion = 'En Operación'
    )
    select jsonb_build_object(
        'rule_version', 'juarez-4', 'min_ccts', 10, 'min_addresses', 5
        {% for relation in ['reports', 'catalogue', 'imip', 'corrections', 'municipality',
                            'directory', 'blocks', 'faces', 'schools'] %}
            , '{{ relation }}', (select md5(coalesce(string_agg(digest, '' order by digest), ''))
                from (select md5(r::text) as digest from {{ relation }} r) as fingerprints)
        {% endfor %}
    )::text as input_identity
{% endmacro %}
