with agg as (
    select * from {{ ref('stg_asp__etats_mensuel_agg') }}
),

af as (
    select
        id_annexe_financiere,
        duree_heure_annuel_etp
    from {{ ref('int_asp__annexe_financiere') }}
)

select
    agg.agregats_id_suivi_mensuel,
    agg.agregats_id_annexe,
    agg.agregats_mois_suivi,
    agg.agregats_annee_suivi,
    agg.agregats_code_etat_suivi_code,
    agg.agregats_date_validation_suivi,
    agg.agregats_nb_tot_salarie,
    agg.agregats_nb_tot_salarie_brsa,
    agg.agregats_nb_tot_heures_tout_salarie,
    (agg.agregats_nb_tot_heures_tout_salarie / af.duree_heure_annuel_etp)      as nombre_etp_consommes_reels_annuels,
    (agg.agregats_nb_tot_heures_tout_salarie / af.duree_heure_annuel_etp) * 12 as nombre_etp_consommes_reels_mensuels
from agg
left join af
    on agg.agregats_id_annexe = af.id_annexe_financiere
