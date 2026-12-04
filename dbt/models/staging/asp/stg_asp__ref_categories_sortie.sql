select
    rcs_id,
    rcs_code,
    rcs_libelle,
    to_date(rcs_date_deb_effet, 'DD/MM/YYYY') as rcs_date_deb_effet,
    to_date(rcs_date_fin_effet, 'DD/MM/YYYY') as rcs_date_fin_effet
from {{ source('fluxIAE', 'fluxIAE_RefCategorieSort') }}
