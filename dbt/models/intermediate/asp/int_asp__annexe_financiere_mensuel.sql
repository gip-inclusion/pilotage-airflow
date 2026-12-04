with af as (
    select * from {{ ref('int_asp__annexe_financiere') }}
),

rsa as (
    select
        code_dpt,
        rmi_valeur,
        rmi_date_debut_effet,
        rmi_date_fin_effet
    from {{ ref('stg_asp__ref_montants_iae') }}
    where rmi_code = 'MT_ME_RSA'
),

mensuel as (
    select
        af.id_structure,
        af.numero_convention,
        af.mesure_dispositif_id,
        af.type_siae,
        af.mesure_dispositif,
        af.numero_annexe_financiere,
        af.id_annexe_financiere,
        af.id_avenant_modification,
        af.etat_annexe_financiere_code,
        af.date_debut_annexe,
        af.date_fin_effet,
        af.departement_id,
        af.duree_mois,
        mois::date                                       as date_effective,
        af.effectif_mensuel_conventionne,
        af.effectif_annuel_conventionne / af.duree_mois  as effectif_annuel_conventionne_mensualise,
        af.montant_total / af.duree_mois                 as montant_total_mensualise,
        af.mt_cofinance / af.duree_mois                  as mt_cofinance_mensualise,
        af.mt_cofinance / af.duree_mois / rsa.rmi_valeur as nb_brsa_cible_mensuel
    from af
    cross join
        lateral generate_series(
            date_trunc('month', af.date_debut_annexe),
            date_trunc('month', af.date_fin_effet),
            interval '1 month'
        ) as mois
    left join rsa
        on
            mois::date between rsa.rmi_date_debut_effet and coalesce(rsa.rmi_date_fin_effet, 'infinity'::date)
            -- barème national (code_dpt vide) sauf Mayotte qui a le sien
            and coalesce(rsa.code_dpt = 976, false) = coalesce(af.departement_id = '976', false)
)

select
    {{ dbt_utils.generate_surrogate_key(['id_annexe_financiere', 'date_effective']) }} as id_annexe_financiere_mensuelle,
    *
from mensuel
