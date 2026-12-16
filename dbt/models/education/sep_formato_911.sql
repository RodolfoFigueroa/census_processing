{{ config(indexes=spatial_index()) }}

with selected as not materialized (
    {{ sep_classroom_reports() }}
),
imip as (
    select *, count(*) over (partition by clave, nivel, turno) as matches
    from {{ source("census_staging", "imip_prepared") }}
),
juarez_reports as materialized (
    select
        r.periodo, r.clavecct, r.nivel, r.turno, r.n_turno, r.localidad,
        {{ sep_school_name("r.n_cct") }} as name,
        {{ sep_normalized_address("r.domicilio") }} as address,
        c.cv_cct, c.catalogue_year, c.geometry as original_geometry,
        {{ sep_school_name("c.c_nombre") }} as catalogue_name,
        {{ sep_normalized_address(sep_catalogue_address()) }} as catalogue_address,
        nullif({{ sep_normalized_text("c.inmueble_c_nom_asen") }}, '') as settlement,
        nullif(ltrim(c.inmueble_cv_loc, '0'), '') as catalogue_locality,
        {# The reader leaves geometry null for unusable coordinate tokens. #}
        case when c.geometry is not null then cast(c.longitud as numeric) end as longitude,
        case when c.geometry is not null then cast(c.latitud as numeric) end as latitude,
        ST_Covers(m.geometry, c.geometry) as inside_municipality,
        i.geometry as imip_geometry,
        'imip_' || i.edition || '/' || i.layer || '/' || i.source_record as imip_source,
        {{ sep_school_name("i.nombre") }} as imip_name,
        {{ sep_normalized_address("i.direccion") }} as imip_address,
        exists (
            select 1 from imip as u where u.clave = r.clavecct and u.nivel = r.nivel
                and u.unknown_shift
        ) as unknown_shift,
        exists (
            select 1 from imip as d where d.clave = r.clavecct and d.nivel = r.nivel
                and d.turno = r.n_turno and d.matches > 1
        ) as ambiguous_imip
    from selected as r
    left join {{ source("census_staging", "sep_centros_trabajo_prepared") }} as c
        on c.cv_cct = r.clavecct and c.catalogue_year = {{ sep_catalogue_year("r.periodo") }}
    left join {{ ref("geometry_2020_mun") }} as m on m.cvegeo = '08037'
    left join imip as i on i.clave = r.clavecct and i.nivel = r.nivel
        and i.turno = r.n_turno and i.matches = 1
    where r.entidad = '08' and r.municipio = '037' and r.periodo in ('I2425', 'I2526')
),
premises as materialized (
    {{ sep_premises("juarez_reports") }}
),
clusters as (
    {{ sep_position_clusters("premises") }}
),
placeholders as (
    select distinct original_geometry as geometry
    from juarez_reports join clusters using (periodo, longitude, latitude)
    where unreliable
),
assessed as materialized (
    select p.*,
        p.original_geometry is not null and p.inside_municipality is true
            and not coalesce(k.unreliable, false) as original_eligible,
        p.imip_geometry is not null and not exists (
            select 1 from placeholders as h where ST_Equals(h.geometry, p.imip_geometry)
        ) as imip_eligible,
        not exists (
            select 1 from placeholders as h where ST_Equals(h.geometry, p.original_geometry)
        ) as transferable,
        {{ sep_identity("catalogue_") }}
            and (p.catalogue_locality = ltrim(p.localidad, '0')) is not false as catalogue_match,
        {{ sep_identity("imip_") }} as imip_match,
        case
            when p.cv_cct is null then 'missing_entry'
            when p.original_geometry is null then 'unusable_point'
            when p.inside_municipality is not true then 'outside_municipality'
            when k.unreliable then 'incompatible_addresses'
            when k.ccts is not null then 'shared_point'
            else 'credible_original'
        end as original_reason
    from premises as p
    left join clusters as k using (periodo, longitude, latitude)
),
evidence as materialized (
    {# The other report supplies its own full catalogue lookup and cluster
       assessment. No catalogue row alone can establish service continuity. #}
    select p.*,
        case when p.original_eligible then p.original_geometry end as paired,
        case when q.original_eligible and q.transferable and q.catalogue_match
            then q.original_geometry end as alternate,
        'sep_' || q.catalogue_year as alternate_source,
        q.original_eligible and q.transferable as alternate_eligible,
        q.catalogue_match as alternate_match,
        case when p.imip_eligible and p.imip_match then p.imip_geometry end as municipal,
        case
            when q.periodo is null then 'missing_counterpart'
            when p.unknown_shift or p.n_turno is null
                or p.n_turno not in ('MATUTINO', 'VESPERTINO', 'NOCTURNO', 'DISCONTINUO')
                then 'unknown_shift'
            when (p.n_turno = q.n_turno) is not true then 'shift_changed'
            when (p.name = q.name) is not true then 'name_changed_or_missing'
            when {{ sep_address_changed('p.', 'q.') }} then 'address_changed_or_missing'
            when (p.localidad = q.localidad) is not true
                or p.settlement <> q.settlement then 'possible_relocation'
        end as review,
        {# One report may omit the road type supplied by the other. #}
        p.catalogue_match is false or p.catalogue_road_type <> q.road_type as paired_conflict,
        q.catalogue_match is false or q.catalogue_road_type <> p.road_type as alternate_conflict,
        p.imip_match is false or p.imip_road_type <> q.road_type as imip_conflict,
        not ({{ sep_compatible_details("p.catalogue_", "q.catalogue_") }}) as catalogue_disagreement,
        not ({{ sep_compatible_details("p.catalogue_", "p.imip_") }}) as paired_imip_disagreement,
        not ({{ sep_compatible_details("q.catalogue_", "p.imip_") }}) as alternate_imip_disagreement
    from assessed as p
    left join assessed as q
        on q.clavecct = p.clavecct and q.nivel = p.nivel
        and q.turno = p.turno and q.periodo <> p.periodo
),
candidates as (
    select *, paired is null and (alternate is not null or municipal is not null) as replacing
    from evidence
),
decisions as (
    select e.*, x.geometry as reviewed_geometry, x.evidence_source,
        case
            when x.periodo is not null then 'manual_exception'
            when paired is not null and catalogue_match is false then 'identity_conflict'
            when review is not null and paired is not null then original_reason
            when review = 'missing_counterpart' and imip_geometry is null and not ambiguous_imip
                then original_reason
            when review is not null then review
            {# A rejected point contributes no distance, but its available
               identity and address evidence can contradict a replacement. #}
            when replacing and paired_conflict then 'identity_conflict'
            when (replacing or alternate_eligible) and alternate_conflict then 'identity_conflict'
            when (replacing or imip_eligible) and imip_conflict then 'identity_conflict'
            when (replacing or (alternate is not null and catalogue_match))
                and catalogue_disagreement then 'identity_conflict'
            when (replacing or (municipal is not null and catalogue_match))
                and paired_imip_disagreement then 'identity_conflict'
            when (replacing or (municipal is not null and alternate_match))
                and alternate_imip_disagreement then 'identity_conflict'
            {# ST_Distance is in meters here. NULL pairs cannot veto recovery. #}
            {% for a, b in [('paired', 'alternate'), ('paired', 'municipal'), ('alternate', 'municipal')] %}
            when ST_Distance({{ a }}, {{ b }}) > {{ var('sep_agreement_m', 50) | float }}
                then 'position_conflict'
            {% endfor %}
            when paired is not null then original_reason
            when alternate is not null then 'alternate_catalogue'
            when municipal is not null then 'exact_imip'
            when ambiguous_imip then 'ambiguous_imip'
            when imip_geometry is not null and not imip_eligible then 'imip_placeholder'
            when imip_geometry is not null or (alternate_eligible and alternate_match is null)
                then 'incomplete_identity'
            else original_reason
        end as reason
    from candidates as e
    left join {{ source("census_staging", "location_corrections_prepared") }} as x
        using (periodo, clavecct, nivel, turno)
),
chosen as (
    select periodo, clavecct, nivel, turno, reason,
        case reason
            when 'manual_exception' then reviewed_geometry
            when original_reason then paired
            when 'alternate_catalogue' then alternate
            when 'exact_imip' then municipal
        end as geometry,
        case reason
            when 'manual_exception' then 'manual_' || evidence_source
            when original_reason then case when paired is not null then 'sep_' || catalogue_year end
            when 'alternate_catalogue' then alternate_source
            when 'exact_imip' then imip_source
        end as location_source
    from decisions
)
select
    r.*,
    case when a.periodo is null then c.geometry else a.geometry end as geometry,
    case
        when a.periodo is null then 'unassessed'
        when a.geometry is null then 'unresolved'
        when a.reason in ('manual_exception', 'alternate_catalogue', 'exact_imip') then 'corrected'
        else 'retained'
    end as location_status,
    case when a.periodo is null and c.geometry is not null then 'sep_' || c.catalogue_year
        else a.location_source end as location_source,
    case
        when a.periodo is not null then a.reason
        when c.cv_cct is null then 'missing_entry'
        when c.geometry is null then 'unusable_point'
        else 'outside_assessment_scope'
    end as location_reason,
    case when a.periodo is null and c.geometry is not null then cast(0 as double precision)
        else ST_Distance(c.geometry, a.geometry) end as location_displacement_m
from selected as r
left join chosen as a using (periodo, clavecct, nivel, turno)
left join {{ source("census_staging", "sep_centros_trabajo_prepared") }} as c
    on c.cv_cct = r.clavecct and c.catalogue_year = {{ sep_catalogue_year("r.periodo") }}
