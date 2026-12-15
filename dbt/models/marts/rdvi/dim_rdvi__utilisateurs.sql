select
    id                                         as id_utilisateur,
    created_at                                 as date_creation,
    created_through                            as origine_creation,
    role,
    rights_opening_date                        as date_ouverture_droits_rsa,
    birth_date                                 as date_naissance,
    updated_at                                 as date_mise_a_jour,
    deleted_at                                 as date_suppression,
    deleted_at is not null                     as is_deleted,
    nullif(trim(email), '') is not null        as has_email,
    nullif(trim(phone_number), '') is not null as has_phone_number
from {{ ref('stg_rdvi__users') }}
