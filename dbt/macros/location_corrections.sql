{% macro invalid_location_corrections() %}
    with selected as (
        {{ sep_classroom_reports() }}
    ),
    matches as materialized (
        select x.*,
            count(*) over (partition by x.periodo, x.clavecct, x.nivel, x.turno) as copies,
            r.entidad, r.municipio,
            {{ sep_school_name('r.n_cct') }} as name,
            {{ sep_school_name('x.expected_name') }} as reviewed_name,
            {{ sep_normalized_address('r.domicilio') }} as address,
            {{ sep_normalized_address('x.expected_address') }} as reviewed_address,
            ST_Covers(m.geometry, x.geometry) as inside_municipality
        from {{ source("census_staging", "location_corrections_prepared") }} as x
        left join selected as r using (periodo, clavecct, nivel, turno)
        left join {{ ref("geometry_2020_mun") }} as m on m.cvegeo = '08037'
    ),
    premises as (
        {{ sep_premises("matches", ["", "reviewed_"]) }}
    ),
    checked as (
        select periodo, clavecct, nivel, turno,
            case
                when copies <> 1 then 'duplicate key'
                when (entidad = '08' and municipio = '037') is not true
                    then 'missing Juárez report'
                when (name = reviewed_name) is not true then 'school name changed or missing'
                when {{ sep_address_changed('', 'reviewed_') }} then 'address changed or missing'
                when inside_municipality is null then 'point or boundary missing'
                when not inside_municipality and nullif(trim(boundary_explanation), '') is null
                    then 'boundary conflict needs explanation'
                when nullif(trim(evidence_source), '') is null
                    or nullif(trim(justification), '') is null then 'missing evidence'
            end as issue
        from premises
    )
    select * from checked where issue is not null
    order by periodo, clavecct, nivel, turno
{% endmacro %}

{% macro validate_location_corrections() %}
    {% if execute %}
        {% set issues = run_query(invalid_location_corrections()).rows %}
        {% if issues | length %}
            {% do exceptions.raise_compiler_error("Invalid location correction: " ~ issues[0] | join(" ")) %}
        {% endif %}
    {% endif %}
{% endmacro %}
