{% macro sep_coverage_inventory(published) %}
    {# Count once per scope. Recompute distinct and partial CCTs for the whole
       cycle because a single CCT can contribute reports to several groups. #}
    select
        periodo, scope,
        case when scope = 'group' then nivel end as nivel,
        case when scope = 'group' then control end as control,
        case when scope = 'group' then substr(cve_loc, 6) end as localidad,
        clavecct, insc_t, aula_u_t, conafe_zero_classrooms,
        location_status in ('retained', 'corrected') as resolved,
        location_status, location_reason, location_source, location_displacement_m
    from {{ published }}
    cross join (select 'cycle' as scope union all select 'group') as scopes
    where cve_loc like '08037%'
        and periodo in ('I2425', 'I2526') and nivel in {{ sep_education_levels() }}
        and location_status in ('retained', 'corrected', 'unresolved')
{% endmacro %}

{% macro sep_coverage(published) %}
    with inventory as (
        {{ sep_coverage_inventory(published) }}
    ), by_cct as (
        select periodo, scope, nivel, control, localidad, clavecct,
            count(*) filter (where location_status = 'retained') as retained,
            count(*) filter (where location_status = 'corrected') as corrected,
            count(*) filter (where not resolved) as unresolved,
            count(*) filter (where resolved) as resolved_reports,
            count(*) as reports,
            {% for measure in ['insc_t', 'aula_u_t'] %}
            sum({{ measure }}) filter (where resolved) as resolved_{{ measure }},
            sum({{ measure }}) as {{ measure }},
            count(*) filter (where {{ measure }} is null) as missing_{{ measure }},
            {% endfor %}
            count(*) filter (where conafe_zero_classrooms) as conafe_reports,
            sum(insc_t) filter (where conafe_zero_classrooms) as conafe_pupils
        from inventory
        group by periodo, scope, nivel, control, localidad, clavecct
    )
    select periodo, scope, nivel, control, localidad,
        sum(retained) as retained, sum(corrected) as corrected, sum(unresolved) as unresolved,
        count(*) as ccts,
        count(*) filter (where resolved_reports > 0 and unresolved > 0) as partial_ccts,
        string_agg(clavecct, ',' order by clavecct)
            filter (where resolved_reports > 0 and unresolved > 0) as partial_codes,
        {% for measure in ['reports', 'insc_t', 'aula_u_t'] %}
        coalesce(sum(resolved_{{ measure }}), 0) as resolved_{{ measure }},
        coalesce(sum({{ measure }}), 0) as {{ measure }},
        case when sum({{ measure }}) > 0
            then round(100.0 * coalesce(sum(resolved_{{ measure }}), 0) / sum({{ measure }}), 2)
        end as {{ measure }}_pct,
        {% if measure != 'reports' %}
        sum(missing_{{ measure }}) as missing_{{ measure }},
        {% endif %}
        {% endfor %}
        sum(conafe_reports) as conafe_reports,
        coalesce(sum(conafe_pupils), 0) as conafe_pupils
    from by_cct
    group by periodo, scope, nivel, control, localidad
    order by periodo, scope, nivel, control, localidad
{% endmacro %}

{% macro sep_location_details(published) %}
    with inventory as (
        {{ sep_coverage_inventory(published) }}
    ), details as (
        select periodo, scope, nivel, control, localidad, location_status,
            case
                when not resolved then location_reason
                else regexp_replace(location_source, '/.*$', '', 'g')
            end as source_or_reason,
            location_displacement_m
        from inventory
        where location_status in ('corrected', 'unresolved')
    )
    select periodo, scope, nivel, control, localidad, location_status, source_or_reason,
        count(*) as reports,
        count(location_displacement_m) as measured,
        round(cast(avg(location_displacement_m) as numeric), 2) as mean_m,
        round(cast(max(location_displacement_m) as numeric), 2) as max_m
    from details
    group by periodo, scope, nivel, control, localidad, location_status, source_or_reason
    order by periodo, scope, nivel, control, localidad, location_status, source_or_reason
{% endmacro %}

{% macro sep_decision_reasons(published) %}
    with inventory as (
        {{ sep_coverage_inventory(published) }}
    )
    select periodo, scope, nivel, control, localidad, location_status, location_reason,
        count(*) as reports
    from inventory
    group by periodo, scope, nivel, control, localidad, location_status, location_reason
    order by periodo, scope, nivel, control, localidad, location_status, location_reason
{% endmacro %}

{% macro log_sep_coverage() %}
    {% if execute %}
        {% set outside_points %}
            with selected as (
                select periodo, clavecct, nivel, turno, geometry,
                    case
                        when substr(location_source, 1, 5) = 'imip_' then 'IMIP'
                        when substr(location_source, 1, 6) = 'denue_' then 'DENUE'
                        when location_source ~ '^manual_imip_[^/]+/[^/]+/[0-9]+$'
                            then 'reviewed IMIP (' || location_source || ')'
                        when location_source ~ '^manual_denue_(2024_11|2025_05)/[0-9]+$'
                            then 'reviewed DENUE (' || location_source || ')'
                    end as supplier
                from {{ this }}
                where location_status = 'corrected'
            )
            select r.periodo, r.clavecct, r.nivel, r.turno, r.supplier
            from selected as r
            join {{ ref("geometry_2020_mun") }} as m on m.cvegeo = '08037'
            where r.supplier is not null and not ST_Covers(m.geometry, r.geometry)
            order by r.periodo, r.clavecct, r.nivel, r.turno
        {% endset %}
        {% for row in run_query(outside_points).rows %}
            {% do exceptions.warn('Formato 911 selected ' ~ row.supplier ~ ' point outside Juárez (08037)'
                ~ ' periodo=' ~ row.periodo ~ ' clavecct=' ~ row.clavecct
                ~ ' nivel=' ~ row.nivel ~ ' turno=' ~ row.turno) %}
        {% endfor %}
        {% for label, query in [('coverage', sep_coverage(this)), ('locations', sep_location_details(this)), ('reasons', sep_decision_reasons(this))] %}
            {% for row in run_query(query).rows %}
                {% set fields = [] %}
                {% for key, value in row.items() %}
                    {% if not (row.scope == 'cycle' and key in ['nivel', 'control', 'localidad'])
                        and not (key in ['measured', 'mean_m', 'max_m'] and row.location_status == 'unresolved') %}
                        {% do fields.append(key ~ '=' ~ ('null' if value is none else value)) %}
                    {% endif %}
                {% endfor %}
                {% do log('Formato 911 Juárez ' ~ label ~ ' ' ~ fields | join(' '), info=true) %}
            {% endfor %}
        {% endfor %}
    {% endif %}
{% endmacro %}
