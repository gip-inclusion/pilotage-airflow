with emi as (
    select * from {{ ref('stg_asp__etats_mensuel_indiv') }}
    -- année en cours (dernière année saisie) et les deux précédentes
    where emi_sme_annee >= (select max(emi_sme_annee) - 2 from {{ ref('stg_asp__etats_mensuel_indiv') }})
),

af as (
    select
        id_annexe_financiere,
        duree_heure_annuel_etp
    from {{ ref('int_asp__annexe_financiere') }}
)

select
    emi.emi_afi_id,
    emi.emi_sme_mois,
    emi.emi_sme_annee,
    emi.emi_esm_etat_code,
    emi.emi_pph_id,
    emi.emi_ctr_id,
    emi.emi_nb_heures_travail,
    emi.emi_mt_salaire_brut,
    emi.emi_salarie_tjs_accomp,
    emi.emi_dsm_id,
    emi.emi_date_validation,
    emi.emi_date_fin_reelle,
    (emi.emi_nb_heures_travail / af.duree_heure_annuel_etp)      as nombre_etp_consommes_reels_annuels,
    (emi.emi_nb_heures_travail / af.duree_heure_annuel_etp) * 12 as nombre_etp_consommes_reels_mensuels
from emi
left join af
    on emi.emi_afi_id = af.id_annexe_financiere
