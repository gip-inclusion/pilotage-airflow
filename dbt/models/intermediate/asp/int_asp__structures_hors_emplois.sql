with types as (
    select * from {{ ref('int_asp__structures_mesures') }}
),

asp as (
    select * from {{ ref('stg_asp__structures') }}
),

ids_emplois as (
    select distinct
        id_strct_mere,
        type
    from {{ ref('int_emplois__structures') }}
    where id_strct_mere is not null
),

sirets_emplois as (
    select distinct
        siret,
        type
    from {{ ref('int_emplois__structures') }}
    where siret is not null
)

-- structures mères ASP ayant au moins une annexe financière, absentes des Emplois pour ce type de SIAE
-- (ni par leur identifiant ASP, ni par leur SIRET, pour ne pas doublonner un établissement existant)
select
    t.id_structure                                           as id_strct_mere,
    t.type_siae,
    asp.structure_denomination                               as nom_asp,
    asp.structure_siret_actualise::text                      as siret,
    asp.structure_code_naf                                   as code_naf,
    asp.structure_adresse_admin_code_insee                   as code_commune,
    t.is_dispositif_dc,
    t.is_dispositif_mp,
    t.is_contrat_passerelle_en_cours,
    case when t.is_annexe_en_cours then 'Oui' else 'Non' end as conventionnee
from types as t
inner join asp
    on t.id_structure = asp.structure_id_siae
left join ids_emplois as ie
    on
        t.id_structure = ie.id_strct_mere
        and t.type_siae = ie.type
left join sirets_emplois as se
    on
        asp.structure_siret_actualise::text = se.siret
        and t.type_siae = se.type
where
    ie.id_strct_mere is null
    and se.siret is null
