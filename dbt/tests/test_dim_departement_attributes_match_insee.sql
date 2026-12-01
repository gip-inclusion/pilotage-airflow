with referentiel as (
    select
        departements.code_departement_insee,
        departements.libelle                                                     as nom_departement,
        departements.code_region_insee,
        regions.libelle                                                          as nom_region,
        concat(departements.code_departement_insee, ' - ', departements.libelle) as nom_departement_complet
    from {{ ref('stg_insee_departements') }} as departements
    left join {{ ref('stg_insee_regions') }} as regions
        on departements.code_region_insee = regions.code_region_insee
)

select
    dimension.code_departement_insee,
    dimension.nom_departement,
    referentiel.nom_departement         as nom_departement_attendu,
    dimension.nom_departement_complet,
    referentiel.nom_departement_complet as nom_departement_complet_attendu,
    dimension.code_region_insee,
    referentiel.code_region_insee       as code_region_insee_attendu,
    dimension.nom_region,
    referentiel.nom_region              as nom_region_attendu
from {{ ref('dim_departement') }} as dimension
inner join referentiel
    on dimension.code_departement_insee = referentiel.code_departement_insee
where
    dimension.nom_departement is distinct from referentiel.nom_departement
    or dimension.nom_departement_complet is distinct from referentiel.nom_departement_complet
    or dimension.code_region_insee is distinct from referentiel.code_region_insee
    or dimension.nom_region is distinct from referentiel.nom_region
