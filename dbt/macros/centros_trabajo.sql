{% macro centros_trabajo_exclusions(published) %}
    with staged_counts as (
        select catalogue_year, count(*) as entries
        from {{ source("census_staging", "sep_centros_trabajo_prepared") }}
        group by catalogue_year
    ),
    selected_counts as (
        select catalogue_year, count(*) as entries
        from {{ published }}
        group by catalogue_year
    )
    select catalogue_year, s.entries - coalesce(p.entries, 0) as excluded
    from staged_counts as s
    left join selected_counts as p using (catalogue_year)
    order by catalogue_year
{% endmacro %}

{% macro log_centros_trabajo_exclusions() %}
    {% if execute %}
        {% for year, excluded in run_query(centros_trabajo_exclusions(this)).rows %}
            {% do log("SEP catalogue " ~ year ~ " excluded " ~ excluded ~ " entries", info=true) %}
        {% endfor %}
    {% endif %}
{% endmacro %}
