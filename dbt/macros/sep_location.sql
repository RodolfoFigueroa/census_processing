{% macro sep_catalogue_year(period) %}
    case {{ period }}
        when 'I2425' then 2024
        when 'I2526' then 2025
    end
{% endmacro %}

{% macro sep_normalized_text(value) %}
    trim(regexp_replace(
        upper(translate(coalesce({{ value }}, ''), 'áéíóúüñÁÉÍÓÚÜÑ', 'AEIOUUNAEIOUUN')),
        '[^A-Z0-9]+', ' ', 'g'
    ))
{% endmacro %}

{% macro sep_school_name(value) %}
    nullif(regexp_replace({{ sep_normalized_text(value) }},
        '^(SIN NOMBRE|SIN DATOS|NO DISPONIBLE|NO ESPECIFICADO|N A|NA|DESCONOCIDO)$', '', 'g'), '')
{% endmacro %}

{% macro sep_normalized_address(value) %}
    {% set substitutions = [
        ('AV|AVDA', 'AVENIDA'),
        ('CLL', 'CALLE'),
        ('BLVD|BULEVAR|BVD', 'BOULEVARD'),
        ('CALZ', 'CALZADA'),
        ('CARR', 'CARRETERA'),
        ('PRIV', 'PRIVADA'),
        ('NTE', 'NORTE'),
        ('PTE', 'PONIENTE'),
        ('OTE', 'ORIENTE'),
        ('INTERIOR', 'INT')
    ] %}
    {% for _ in substitutions %}regexp_replace({% endfor %}
        trim(regexp_replace(
            regexp_replace(regexp_replace({{ sep_normalized_text(value) }},
                '^C ', 'CALLE ', 'g'),
                '(^| )((EXT|EXTERIOR) )?(SIN NUMERO|SIN NUM|S NUMERO|S NUM|S N|SN)( |$)', ' ', 'g'),
            '(^| )(NUMERO|NUM|NO|EXT|EXTERIOR) ([0-9])', '\1\3', 'g'
        ))
    {% for pattern, replacement in substitutions %}
        , '(^| )({{ pattern }})( |$)', '\1{{ replacement }}\3', 'g')
    {% endfor %}
{% endmacro %}

{# Do not treat a numbered street such as Calle 5 as a building number. #}
{% macro sep_street(address) %}
    case
        when {{ address }} ~ '^(CALLE|AVENIDA|BOULEVARD|CALZADA|PRIVADA) [0-9]+$'
            then {{ address }}
        else regexp_replace({{ address }}, ' (EXT )?[0-9]+[A-Z]?$', '', 'g')
    end
{% endmacro %}

{% macro sep_distinctive_street(street) %}
    {{ street }} <> ''
    and not ({{ street }} ~ '^(AVENIDA |CALLE |BOULEVARD |CALZADA |PRIVADA |CARRETERA )?(CALLE|AVENIDA|BOULEVARD|CALZADA|PRIVADA|CARRETERA|DOMICILIO|DOMICILIO CONOCIDO|CONOCIDO|SIN NOMBRE|SIN CALLE|SIN DOMICILIO|SIN DIRECCION|SIN DATOS|NO DISPONIBLE|NO ESPECIFICADO|S D|N A|NA|NINGUNO|NINGUNA|DESCONOCIDO)$')
    and not ({{ street }} ~ '^[0-9]+[A-Z]?$')
{% endmacro %}

{# SEP provides numeric and alphabetic parts separately. Discard placeholder
   tokens before concatenation, retaining genuine suffixes such as 12B. #}
{% macro sep_number_component(value) %}
    regexp_replace({{ sep_normalized_text(value) }},
        '^(0+|N A|NA|S N|SN|SIN NUMERO|SIN NUM|S NUMERO|S NUM)$', '', 'g')
{% endmacro %}

{% macro sep_catalogue_address() %}
    {# A generic street keeps a standalone exterior in the number field
       without supplying a distinctive street for an identity match. #}
    coalesce(nullif(trim(c.inmueble_c_vialidad_principal), ''), 'SIN CALLE') || ' ' ||
    {{ sep_number_component("c.inmueble_n_extnum") }} ||
    {{ sep_number_component("c.inmueble_c_extalf") }} ||
    coalesce(' INT ' || nullif(
        {{ sep_number_component("c.inmueble_n_intnum") }} ||
        {{ sep_number_component("c.inmueble_c_intalf") }}, ''
    ), '')
{% endmacro %}

{# Parse each address once. Compare a street, exterior and unit separately so
   that an interior number never supplies missing exterior evidence. #}
{% macro sep_premises(reports, prefixes=['', 'catalogue_', 'imip_']) %}
    {% set road_type = '^(CALLE|AVENIDA|BOULEVARD|CALZADA|PRIVADA|CARRETERA) ' %}
    with buildings as materialized (
        select *
        {% for prefix in prefixes %}
            , regexp_replace({{ prefix }}address, ' INT .+$', '', 'g') as {{ prefix }}building
        {% endfor %}
        from {{ reports }}
    ),
    streets as materialized (
        select *
        {% for prefix in prefixes %}
            , {{ sep_street(prefix ~ 'building') }} as {{ prefix }}street
            , nullif(substr({{ prefix }}address, length({{ prefix }}building) + 2), '') as {{ prefix }}interior
        {% endfor %}
        from buildings
    )
    select *
    {% for prefix in prefixes %}
        , nullif(substr({{ prefix }}building, length({{ prefix }}street) + 2), '') as {{ prefix }}exterior
        , case when {{ prefix }}street ~ '{{ road_type }}'
            then regexp_replace({{ prefix }}street, ' .+$', '', 'g') end as {{ prefix }}road_type
        , case when {{ sep_distinctive_street(prefix ~ 'street') }}
            then regexp_replace({{ prefix }}street, '{{ road_type }}', '', 'g') end as {{ prefix }}distinctive
    {% endfor %}
    from streets
{% endmacro %}

{% macro sep_compatible_details(a, b) %}
    ({{ a }}road_type = {{ b }}road_type) is not false
    and ({{ a }}exterior = {{ b }}exterior) is not false
    and ({{ a }}interior = {{ b }}interior) is not false
    and not (
        ({{ a }}interior is not null and {{ a }}exterior is null and {{ b }}exterior is not null)
        or ({{ b }}interior is not null and {{ b }}exterior is null and {{ a }}exterior is not null)
    )
{% endmacro %}

{# NULL means incomplete evidence, false means conflicting evidence. #}
{% macro sep_identity(prefix) %}
    name = {{ prefix }}name
    and distinctive = {{ prefix }}distinctive
    and {{ sep_compatible_details('', prefix) }}
{% endmacro %}

{# Matching addresses must agree on exterior and interior numbers. #}
{% macro sep_address_changed(a, b) %}
    ({{ a }}distinctive = {{ b }}distinctive) is not true
    or {{ a }}road_type <> {{ b }}road_type
    or coalesce({{ a }}exterior, '') <> coalesce({{ b }}exterior, '')
    or coalesce({{ a }}interior, '') <> coalesce({{ b }}interior, '')
{% endmacro %}

{% macro sep_position_clusters(premises) %}
    {# Count inventory CCTs independently of shifts and address availability. #}
    with repeated as (
        select periodo, longitude, latitude, count(distinct clavecct) as ccts
        from {{ premises }}
        where original_geometry is not null
        group by periodo, longitude, latitude
        having count(distinct clavecct) >= {{ var('sep_cluster_min_ccts', 10) | int }}
    ),
    {# Interiors at one building do not establish separate campuses. #}
    addresses as (
        select distinct periodo, longitude, latitude, distinctive, road_type, exterior
        from {{ premises }}
        join repeated using (periodo, longitude, latitude)
        where distinctive is not null
    ),
    details as (
        select periodo, longitude, latitude, distinctive,
            count(*) filter (where road_type is not null and exterior is not null) as complete,
            count(distinct road_type) - count(distinct road_type) filter (where exterior is not null) as types_only,
            count(distinct exterior) - count(distinct exterior) filter (where road_type is not null) as numbers_only
        from addresses
        group by periodo, longitude, latitude, distinctive
    )
    {# Count only demonstrably incompatible buildings. Missing details may
       match a complete address. Each remaining type can share a building
       with one remaining number, e.g. Calle Pino and Pino 12. #}
    select periodo, longitude, latitude, ccts,
        sum(case
            when distinctive is null then 0
            when complete + types_only + numbers_only = 0 then 1
            else complete + case when types_only > numbers_only then types_only else numbers_only end
        end)
            >= {{ var('sep_cluster_min_addresses', 5) | int }} as unreliable
    from repeated
    left join details using (periodo, longitude, latitude)
    group by periodo, longitude, latitude, ccts
{% endmacro %}
