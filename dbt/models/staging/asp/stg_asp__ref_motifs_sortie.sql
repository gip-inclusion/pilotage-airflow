select
    rms_id,
    rms_code,
    rms_libelle,
    rme_id,
    rcs_id,
    to_date(rms_date_deb_effet, 'DD/MM/YYYY') as rms_date_deb_effet,
    to_date(rms_date_fin_effet, 'DD/MM/YYYY') as rms_date_fin_effet
from {{ source('fluxIAE', 'fluxIAE_RefMotifSort') }}
