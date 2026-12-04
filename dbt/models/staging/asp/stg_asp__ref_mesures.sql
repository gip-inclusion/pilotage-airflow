select
    rme_id,
    rme_code_mesure,
    rme_code_mesure_disp,
    rme_libelle_mesure,
    rdi_id,
    to_date(rme_date_debut_effet, 'DD/MM/YYYY') as rme_date_debut_effet,
    to_date(rme_date_fin_effet, 'DD/MM/YYYY')   as rme_date_fin_effet
from {{ source('fluxIAE', 'fluxIAE_RefMesure') }}
