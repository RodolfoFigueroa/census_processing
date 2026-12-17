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

{# Parse each address once. Compare a street, exterior and unit separately so
   that an interior number never supplies missing exterior evidence. #}
{% macro sep_premises(reports, prefixes) %}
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

{# Matching addresses must agree on exterior and interior numbers. #}
{% macro sep_address_changed(a, b) %}
    ({{ a }}distinctive = {{ b }}distinctive) is not true
    or {{ a }}road_type <> {{ b }}road_type
    or coalesce({{ a }}exterior, '') <> coalesce({{ b }}exterior, '')
    or coalesce({{ a }}interior, '') <> coalesce({{ b }}interior, '')
{% endmacro %}
