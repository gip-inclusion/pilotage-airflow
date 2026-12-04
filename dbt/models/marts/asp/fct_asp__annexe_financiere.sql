with af as (
    select * from {{ ref('int_asp__annexe_financiere_mensuel') }}
),

agg as (
    select * from {{ ref('int_asp__etats_mensuels_agg') }}
),

-- structures mères ASP (importées dans les Emplois ou non), une par couple (id ASP, type de SIAE)
etablissements as (
    select
        id,
        id_strct_mere,
        type_structure
    from {{ ref('dim_emplois__etablissements') }}
    where source in ('Export ASP', 'Flux ASP')
),

structures_asp as (
    select
        structure_id_siae,
        structure_siret_actualise::text as siret
    from {{ ref('stg_asp__structures') }}
),

-- repli par SIRET (antenne par exemple) : un seul établissement par couple (SIRET, type de SIAE), le plus ancien
etablissements_siret as (
    select distinct on (siret, type_structure)
        id,
        siret,
        type_structure
    from {{ ref('dim_emplois__etablissements') }}
    where uid_structure is not null and siret is not null
    order by siret asc, type_structure asc, date_inscription_emplois asc, id asc
)

select
    af.id_annexe_financiere_mensuelle,
    af.numero_convention,
    af.mesure_dispositif,
    af.numero_annexe_financiere,
    af.id_annexe_financiere,
    af.etat_annexe_financiere_code,
    af.date_debut_annexe,
    af.date_fin_effet,
    af.departement_id,
    af.duree_mois,
    af.date_effective,
    af.effectif_mensuel_conventionne,
    af.effectif_annuel_conventionne_mensualise,
    af.montant_total_mensualise,
    af.mt_cofinance_mensualise,
    af.nb_brsa_cible_mensuel,
    agg.agregats_code_etat_suivi_code,
    agg.agregats_nb_tot_salarie_brsa,
    agg.nombre_etp_consommes_reels_annuels,
    agg.nombre_etp_consommes_reels_mensuels,
    coalesce(etab.id, etab_siret.id) as id_etablissement
from af
left join etablissements as etab
    on
        af.id_structure = etab.id_strct_mere
        and af.type_siae = etab.type_structure
left join structures_asp
    on af.id_structure = structures_asp.structure_id_siae
left join etablissements_siret as etab_siret
    on
        structures_asp.siret = etab_siret.siret
        and af.type_siae = etab_siret.type_structure
left join agg
    on
        af.id_annexe_financiere = agg.agregats_id_annexe
        and extract(year from af.date_effective) = agg.agregats_annee_suivi
        and extract(month from af.date_effective) = agg.agregats_mois_suivi
-- année en cours (dernière année saisie dans les états mensuels) et les deux précédentes
where extract(year from af.date_effective) >= (select max(agregats_annee_suivi) - 2 from {{ ref('int_asp__etats_mensuels_agg') }})
