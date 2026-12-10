with af as (
    select * from {{ ref('int_asp__annexe_financiere_mensuel') }}
),

agg as (
    select * from {{ ref('int_asp__etats_mensuels_agg') }}
)

select
    af.*,
    agg.agregats_code_etat_suivi_code,
    agg.agregats_nb_tot_salarie_brsa,
    agg.nombre_etp_consommes_reels_annuels,
    agg.nombre_etp_consommes_reels_mensuels
from af
left join agg
    on
        af.id_annexe_financiere = agg.agregats_id_annexe
        and extract(year from af.date_effective) = agg.agregats_annee_suivi
        and extract(month from af.date_effective) = agg.agregats_mois_suivi
-- année en cours (dernière année saisie dans les états mensuels) et les deux précédentes
where extract(year from af.date_effective) >= (select max(agregats_annee_suivi) - 2 from {{ ref('int_asp__etats_mensuels_agg') }})
