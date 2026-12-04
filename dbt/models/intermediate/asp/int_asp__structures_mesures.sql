with af as (
    select * from {{ ref('int_asp__annexe_financiere') }}
),

mesures as (
    select * from {{ ref('int_asp__mesure') }}
)

select
    af.id_structure,
    af.type_siae,
    bool_or(m.dispositif = 'DC')                                             as is_dispositif_dc,
    bool_or(m.dispositif = 'MP')                                             as is_dispositif_mp,
    bool_or(
        m.is_contrat_passerelle
        and current_date between af.date_debut_annexe and af.date_fin_effet
    )                                                                        as is_contrat_passerelle_en_cours,
    bool_or(current_date between af.date_debut_annexe and af.date_fin_effet) as is_annexe_en_cours
from af
inner join mesures as m
    on af.mesure_dispositif_id = m.mesure_dispositif_id
group by af.id_structure, af.type_siae
