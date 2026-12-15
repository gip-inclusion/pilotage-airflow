with organisations as (
    select * from {{ ref('stg_rdvi__organisations') }}
),

departements_rdvi as (
    select * from {{ ref('stg_rdvi__departments') }}
),

dim_departement as (
    select * from {{ ref('dim_departement') }}
)

select
    organisations.id   as id_organisation,
    organisations.name as nom_organisation,
    dim_departement.code_departement_insee,
    dim_departement.nom_departement,
    dim_departement.nom_region
from organisations
left join departements_rdvi
    on organisations.department_id = departements_rdvi.id
left join dim_departement
    on departements_rdvi.number = dim_departement.code_departement_insee
