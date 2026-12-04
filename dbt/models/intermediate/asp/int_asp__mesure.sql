select
    rme_id                                            as mesure_dispositif_id,
    rme_code_mesure                                   as code_mesure,
    rme_code_mesure_disp                              as code_mesure_dispositif,
    rme_libelle_mesure                                as libelle_mesure,
    rme_date_debut_effet                              as date_debut_effet,
    rme_date_fin_effet                                as date_fin_effet,
    -- les mesures contrat passerelle (ACIPA, EIPA) relèvent du type de SIAE ACI ou EI
    case
        when rme_code_mesure in ('ACIPA', 'EIPA') then left(rme_code_mesure, -2)
        else rme_code_mesure
    end                                               as type_siae,
    rme_code_mesure in ('ACIPA', 'EIPA')              as is_contrat_passerelle,
    case rdi_id when 1 then 'DC' when 2 then 'MP' end as dispositif
from {{ ref('stg_asp__ref_mesures') }}
