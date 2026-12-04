with af as (
    select
        *,
        -- ex: ACI034150012 -> 034 (3 caractères suivant le type de structure, ACI_DC -> ACI)
        substring(
            trim(af_numero_annexe_financiere)
            from char_length(af_mesure_dispositif_code) - 2 for 3
        )                                                                                     as af_code_dep_brut,
        -- mois calendaires couverts par l'annexe, bornes incluses
        (date_part('year', af_date_fin_effet) - date_part('year', af_date_debut_effet)) * 12
        + date_part('month', af_date_fin_effet) - date_part('month', af_date_debut_effet) + 1 as duree_mois
    from {{ ref('stg_asp__annexe_financiere') }}
    where
        af_etat_annexe_financiere_code in ('VALIDE', 'PROVISOIRE', 'CLOTURE')
        and af_mesure_dispositif_id != 5 -- we do not want the FDI
),

mesures as (
    select * from {{ ref('int_asp__mesure') }}
)

-- la source a une ligne par motif de rejet : une ligne par annexe, avenant le plus récent
select distinct on (af.af_id_annexe_financiere)
    af.af_id_structure                              as id_structure,
    af.af_numero_convention                         as numero_convention,
    af.af_mesure_dispositif_id                      as mesure_dispositif_id,
    m.type_siae,
    m.code_mesure_dispositif                        as mesure_dispositif,
    af.af_numero_annexe_financiere                  as numero_annexe_financiere,
    af.af_id_annexe_financiere                      as id_annexe_financiere,
    af.af_id_avenant_modification                   as id_avenant_modification,
    af.af_etat_annexe_financiere_code               as etat_annexe_financiere_code,
    af.af_etp_postes_insertion                      as effectif_mensuel_conventionne,
    af.af_duree_heure_annuel_etp_valeur             as duree_heure_annuel_etp,
    af.af_montant_total_annuel                      as montant_total,
    af.af_mt_cofinance                              as mt_cofinance,
    af.af_date_debut_effet                          as date_debut_annexe,
    af.af_date_fin_effet                            as date_fin_effet,
    af.duree_mois,
    -- etp × durée de l'annexe en mois / 12
    af.af_etp_postes_insertion * af.duree_mois / 12 as effectif_annuel_conventionne,
    case
        when left(af.af_code_dep_brut, 1) = '0' then substring(af.af_code_dep_brut from 2 for 2)
        when left(af.af_code_dep_brut, 2) = '59' then '59'  -- anciens numéros type ACI59VXX2010
        else af.af_code_dep_brut
    end                                             as departement_id
from af
left join mesures as m
    on af.af_mesure_dispositif_id = m.mesure_dispositif_id
order by af.af_id_annexe_financiere asc, af.af_id_avenant_modification desc
