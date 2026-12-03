select
    id,
    participation_id,
    event,
    format,
    rdv_solidarites_rdv_id,
    delivery_status,
    sms_provider,
    created_at::timestamp                     as created_at,
    updated_at::timestamp                     as updated_at,
    last_brevo_webhook_received_at::timestamp as last_brevo_webhook_received_at
from {{ source('rdv_insertion', 'notifications') }}
