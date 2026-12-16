with evenements as (
    select
        date_de_creation                        as date_jour,
        user_kind,
        origin_source,
        oriented_service_code_departement_insee as departement,
        oriented_service_nom_region             as region,
        true                                    as est_orientation
    from {{ ref('rpt_dora__orientations') }}

    union all

    select
        date_de_creation                  as date_jour,
        user_kind,
        origin_source,
        target_structure_code_departement as departement,
        target_structure_region           as region,
        false                             as est_orientation
    from {{ ref('rpt_dora__imer') }}
),

activite as (
    select
        date_jour,
        user_kind,
        origin_source,
        departement,
        region,
        count(*) filter (where est_orientation)     as nb_orientations,
        count(*) filter (where not est_orientation) as nb_imer
    from evenements
    where date_jour < current_date
    group by date_jour, user_kind, origin_source, departement, region
),

-- Garder les combinaisons historiques même si elles sont inactives sur la période demandée.
combinaisons as (
    select distinct
        user_kind,
        origin_source,
        departement,
        region
    from activite
),

jours as (
    select date_jour
    from {{ ref('dim_date') }}
    where
        not est_weekend
        and date_jour >= (select min(date_jour) from activite)
        and date_jour < current_date
)

select
    jours.date_jour,
    combinaisons.user_kind,
    combinaisons.origin_source,
    combinaisons.departement,
    combinaisons.region,
    coalesce(activite.nb_orientations, 0) as nb_orientations,
    coalesce(activite.nb_imer, 0)         as nb_imer
from jours
cross join combinaisons
left join activite
    on
        jours.date_jour = activite.date_jour
        and combinaisons.origin_source = activite.origin_source
        and combinaisons.user_kind is not distinct from activite.user_kind
        and combinaisons.departement is not distinct from activite.departement
        and combinaisons.region is not distinct from activite.region
