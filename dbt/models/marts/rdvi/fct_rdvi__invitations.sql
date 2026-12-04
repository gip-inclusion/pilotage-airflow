with invitations as (
    select * from {{ ref('int_rdvi__invitations') }}
),

convocations as (
    select * from {{ ref('int_rdvi__convocations') }}
),

follow_ups as (
    select * from {{ ref('stg_rdvi__follow_ups') }}
),

motif_categories as (
    select * from {{ ref('stg_rdvi__motif_categories') }}
),

communications as (
    select
        invitation_id,
        'invitation'::text as "type",
        user_id,
        follow_up_id,
        null::bigint       as rdv_id,
        created_at,
        source_invitation_ids,
        array[]::bigint[]  as source_notification_ids,
        is_delivered,
        delivery_status_email,
        delivery_status_sms,
        delivery_status_postal,
        failed_formats,
        delivered_origins,
        failed_origins
    from invitations

    union all

    select
        convocation_id      as invitation_id,
        'convocation'::text as "type",
        user_id,
        follow_up_id,
        rdv_id,
        created_at,
        array[]::bigint[]   as source_invitation_ids,
        source_notification_ids,
        is_delivered,
        delivery_status_email,
        delivery_status_sms,
        delivery_status_postal,
        failed_formats,
        array[]::text[]     as delivered_origins,
        array[]::text[]     as failed_origins
    from convocations
)

select
    communications.invitation_id,
    communications.type,
    communications.user_id,
    communications.follow_up_id,
    communications.rdv_id,
    follow_ups.motif_category_id,
    motif_categories.name                                      as motif_category_name,
    communications.created_at,
    {{ date_id_from_date("communications.created_at::date") }} as created_date_id,
    communications.source_invitation_ids,
    communications.source_notification_ids,
    communications.is_delivered,
    communications.delivery_status_email,
    communications.delivery_status_sms,
    communications.delivery_status_postal,
    communications.failed_formats,
    communications.delivered_origins,
    communications.failed_origins
from communications
left join follow_ups
    on communications.follow_up_id = follow_ups.id
left join motif_categories
    on follow_ups.motif_category_id = motif_categories.id
