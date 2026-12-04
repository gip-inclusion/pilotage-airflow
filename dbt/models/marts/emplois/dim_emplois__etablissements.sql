with structures as (
    select
        *,
        count(*) over (partition by siret) as nb_siret
    from {{ ref('int_emplois__structures') }}
),

organisations as (
    select
        *,
        count(*) over (partition by siret)                               as nb_siret,
        count(*) filter (where type = 'Autre') over (partition by siret) as nb_siret_autre
    from {{ ref('stg_emplois__organisations') }}
),

-- Rapprochement 1:1 par SIRET : structure seule sur son SIRET et organisation seule
-- ou unique organisation de type Autre parmi celles partageant le SIRET
correspondances as (
    select
        s.uid as uid_structure,
        o.uid as uid_organisation
    from structures as s
    inner join organisations as o on s.siret = o.siret
    where
        s.nb_siret = 1
        and (o.nb_siret = 1 or (o.type = 'Autre' and o.nb_siret_autre = 1))
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['s.uid', 'o.uid']) }} as id,
        s.uid                                                      as uid_structure,
        s.id                                                       as id_structure,
        o.uid                                                      as uid_organisation,
        o.id                                                       as id_organisation,
        s.nom_emplois                                              as nom_structure,
        o.nom                                                      as nom_organisation,
        s.conventionnee                                            as structure_conventionnee,
        s.id_strct_mere,
        s.nom_asp                                                  as nom_structure_asp,
        s.type                                                     as type_structure,
        o.type                                                     as type_organisation,
        o.type_complet,
        o.habilitee,
        s.code_naf,
        o.code_safir,
        s.source,
        s.is_dispositif_dc,
        s.is_dispositif_mp,
        s.is_contrat_passerelle_en_cours,
        case
            when s.uid is null then 'organisation'
            when o.uid is null then 'structure'
            else 'structure_organisation'
        end                                                        as type_etablissement,
        coalesce(s.siret, o.siret)                                 as siret,
        coalesce(s.code_commune, o.code_commune)                   as code_commune,
        least(s.date_inscription_emplois, o.date_inscription)      as date_inscription_emplois,
        greatest(s.connexion_emplois, o.active)                    as connexion_emplois,
        case
            when s.uid is null then false
            else nullif(s.type, '') in ('ACI', 'AI', 'EI', 'EITI', 'ETTI')
        end                                                        as is_siae
    from structures as s
    left join correspondances as c on s.uid = c.uid_structure
    full outer join organisations as o on c.uid_organisation = o.uid
)

select * from final
union all
-- structures mères ASP absentes des Emplois, ajoutées sans rapprochement par SIRET
-- (les null sont typés par la première branche de l'union, ce qui serait perdu dans un CTE)
select
    {{ dbt_utils.generate_surrogate_key(['id_strct_mere', 'type_siae']) }} as id,
    null                                                                   as uid_structure,
    null                                                                   as id_structure,
    null                                                                   as uid_organisation,
    null                                                                   as id_organisation,
    nom_asp                                                                as nom_structure,
    null                                                                   as nom_organisation,
    conventionnee                                                          as structure_conventionnee,
    id_strct_mere,
    nom_asp                                                                as nom_structure_asp,
    type_siae                                                              as type_structure,
    null                                                                   as type_organisation,
    null                                                                   as type_complet,
    null                                                                   as habilitee,
    code_naf,
    null                                                                   as code_safir,
    'Flux ASP'                                                             as source,
    is_dispositif_dc,
    is_dispositif_mp,
    is_contrat_passerelle_en_cours,
    'structure'                                                            as type_etablissement,
    siret,
    code_commune,
    null                                                                   as date_inscription_emplois,
    null                                                                   as connexion_emplois,
    true                                                                   as is_siae
from {{ ref('int_asp__structures_hors_emplois') }}
