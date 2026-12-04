select
    rmi_id,
    rmi_code,
    rmi_libelle,
    rmi_valeur,
    rme_id,
    code_dpt,
    to_date(rmi_date_debut_effet, 'DD/MM/YYYY') as rmi_date_debut_effet,
    to_date(rmi_date_fin_effet, 'DD/MM/YYYY')   as rmi_date_fin_effet
from {{ source('fluxIAE', 'fluxIAE_RefMontantIae') }}
