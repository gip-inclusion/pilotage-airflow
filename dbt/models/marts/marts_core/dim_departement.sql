select distinct
    code_departement_insee,
    nom_departement,
    nom_departement_complet,
    code_region_insee,
    nom_region
from {{ ref('dim_commune') }}
