{% macro sep_education_levels() %}
    ('PREESCOLAR', 'PRIMARIA', 'SECUNDARIA')
{% endmacro %}

{% macro formato_911_selection_summary() %}
    select
        periodo,
        nivel,
        subnivel,
        count(*) as reports,
        case
            when (nivel in {{ sep_education_levels() }}) is not true then 'excluded'
            when (nivel, subnivel) in (
                ('PREESCOLAR', 'PREESCOLAR GENERAL'),
                ('PREESCOLAR', 'PREESCOLAR INDIGENA'),
                ('PREESCOLAR', 'PREESCOLAR CONAFE'),
                ('PREESCOLAR', 'PREESCOLAR CENDI'),
                ('PRIMARIA', 'PRIMARIA GENERAL'),
                ('PRIMARIA', 'PRIMARIA INDIGENA'),
                ('PRIMARIA', 'PRIMARIA CONAFE'),
                ('SECUNDARIA', 'SECUNDARIA GENERAL'),
                ('SECUNDARIA', 'SECUNDARIA TECNICA'),
                ('SECUNDARIA', 'SECUNDARIA CONAFE'),
                ('SECUNDARIA', 'TELESECUNDARIA')
            ) then 'selected'
            else 'selected (review unfamiliar sublevel)'
        end as status
    from {{ source("census_staging", "sep_formato_911_prepared") }}
    group by periodo, nivel, subnivel
    order by periodo, nivel, subnivel
{% endmacro %}

{% macro log_formato_911_selection() %}
    {% if execute %}
        {% for row in run_query(formato_911_selection_summary()).rows %}
            {% do log("Formato 911 " ~ row | join(" "), info=true) %}
        {% endfor %}
    {% endif %}
{% endmacro %}
