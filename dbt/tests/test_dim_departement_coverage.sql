with dimension as (
    select code_departement_insee
    from {{ ref('dim_departement') }}
),

referentiel as (
    select code_departement_insee
    from {{ ref('stg_insee_departements') }}
)

select
    coalesce(dimension.code_departement_insee, referentiel.code_departement_insee) as code_departement_insee,
    case
        when referentiel.code_departement_insee is null then 'absent du référentiel INSEE'
        else 'absent de dim_departement'
    end                                                                            as anomalie
from dimension
full outer join referentiel
    on dimension.code_departement_insee = referentiel.code_departement_insee
where
    dimension.code_departement_insee is null
    or referentiel.code_departement_insee is null
