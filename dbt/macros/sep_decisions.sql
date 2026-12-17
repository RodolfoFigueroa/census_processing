{% macro lock_sep_publication_inputs() %}
    {# Hold the staging snapshot through validation and the national join.
       An absent decision table fails here, even for an empty inventory. #}
    lock table {{ source("census_staging", "sep_location_decisions_prepared") }},
        {{ source("census_staging", "sep_formato_911_prepared") }},
        {{ source("census_staging", "sep_centros_trabajo_prepared") }},
        {{ source("census_staging", "location_corrections_prepared") }}
    in share mode
{% endmacro %}

{% macro invalid_sep_decisions() %}
    with reports as (
        select periodo, clavecct, nivel, turno, {{ sep_catalogue_year("periodo") }} as paired_year
        from {{ source("census_staging", "sep_formato_911_prepared") }}
        where cve_loc like '08037%' and periodo in ('I2425', 'I2526')
            and nivel in {{ sep_education_levels() }}
    ), catalogue as materialized (
        select cv_cct, catalogue_year, geometry
        from {{ source("census_staging", "sep_centros_trabajo_prepared") }}
        where cv_cct in (select clavecct from reports) and catalogue_year in (2024, 2025)
    ), decisions as (
        select *, count(*) over (partition by periodo, clavecct, nivel, turno) as copies
        from {{ source("census_staging", "sep_location_decisions_prepared") }}
    ), checked as (
        select periodo, clavecct, nivel, turno,
            case
                when r.periodo is null then 'unexpected decision'
                when d.copies is null then 'missing decision'
                when d.copies <> 1 then 'duplicate decision'
                when x.clavecct is not null and (
                    d.location_source = 'manual_' || x.evidence_source
                    and d.geometry = x.geometry
                ) is not true then 'missing reviewed point'
                when d.location_status = 'unresolved' then
                    case when (d.geometry is null and d.location_source is null
                        and d.location_displacement_m is null
                        and d.location_reason in ('missing_identity', 'unusable_point', 'competing_premises')
                    ) is not true then 'invalid unresolved decision' end
                when (d.geometry is not null and ST_GeometryType(d.geometry) = 'ST_Point'
                    and ST_SRID(d.geometry) = 6372 and not ST_IsEmpty(d.geometry)
                    and ST_IsValid(d.geometry)) is not true then 'invalid selected point'
                when (d.location_displacement_m is null) <> (c.geometry is null)
                    or d.location_displacement_m < 0
                    or abs(d.location_displacement_m - ST_Distance(c.geometry, d.geometry)) > 0.000001
                    then 'invalid displacement'
                when (case
                    when x.clavecct is not null then
                        d.location_status = 'corrected' and d.location_reason = 'manual_exception'
                    when d.location_source ~ '^denue_(2024_11|2025_05)/[0-9]+$' then
                        d.location_status = 'corrected' and d.location_reason = 'denue_fallback'
                    when d.location_reason in ('corroborated_position', 'campus_agreement',
                        'denue_agreement', 'address_agreement', 'school_identity') then
                        case
                            when d.location_source = 'sep_' || r.paired_year then
                                d.location_status = 'retained' and d.geometry = c.geometry
                                and d.location_displacement_m = 0
                            when d.location_source in ('sep_2024', 'sep_2025') then
                                d.location_status = 'corrected' and d.geometry = a.geometry
                            when d.location_source ~ '^imip_[^/]+/[^/]+/[0-9]+$' then
                                d.location_status = 'corrected'
                        end
                end) is not true then 'invalid source, status or reason'
            end as issue
        from reports r
        full join decisions d using (periodo, clavecct, nivel, turno)
        left join {{ source("census_staging", "location_corrections_prepared") }} x
            using (periodo, clavecct, nivel, turno)
        left join catalogue c
            on c.cv_cct = r.clavecct and c.catalogue_year = r.paired_year
        left join catalogue a
            on a.cv_cct = r.clavecct and a.catalogue_year in (2024, 2025)
            and a.catalogue_year <> r.paired_year
    )
    select * from checked where issue is not null order by periodo, clavecct, nivel, turno limit 1
{% endmacro %}

{% macro validate_sep_decisions() %}
    {% if execute %}
        {% set freshness %}
            select obj_description(to_regclass('{{ source("census_staging", "sep_location_decisions_prepared") }}'),
                'pg_class') is distinct from input_identity as stale
            from ({{ sep_reconciliation_identity() }}) as current_inputs
        {% endset %}
        {% if run_query(freshness).rows[0][0] %}
            {% do exceptions.raise_compiler_error("Stale Formato 911 decisions. Refresh staging/education/location_decisions in Dagster.") %}
        {% endif %}
        {% set issues = run_query(invalid_sep_decisions()).rows %}
        {% if issues | length %}
            {% do exceptions.raise_compiler_error("Invalid Formato 911 decisions: " ~ issues[0] | join(" ")) %}
        {% endif %}
    {% endif %}
{% endmacro %}
