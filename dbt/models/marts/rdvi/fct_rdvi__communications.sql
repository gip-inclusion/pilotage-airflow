with invitations as (
    select * from {{ ref('int_rdvi__invitations') }}
),

attributions as (
    select * from {{ ref('int_rdvi__invitation_rdv_attribution') }}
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
        invitations.invitation_id as communication_id,
        'invitation'::text        as "type",
        user_id,
        follow_up_id,
        attributions.rdv_id,
        attributions.rdv_attribution_comment,
        created_at,
        source_invitation_ids,
        array[]::bigint[]         as source_notification_ids,
        is_delivered,
        delivery_status_email,
        delivery_status_sms,
        delivery_status_postal,
        failed_formats,
        delivered_origins,
        failed_origins
    from invitations
    left join attributions
        on invitations.invitation_id = attributions.invitation_id

    union all

    select
        convocation_id      as communication_id,
        'convocation'::text as "type",
        user_id,
        follow_up_id,
        rdv_id,
        null::text          as rdv_attribution_comment,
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
    communications.communication_id                            as id_communication,
    communications.type,
    communications.user_id                                     as id_utilisateur,
    communications.follow_up_id                                as id_suivi,
    communications.rdv_id                                      as id_rdv,
    communications.rdv_attribution_comment                     as commentaire_attribution_rdv,
    follow_ups.motif_category_id                               as id_categorie_motif,
    motif_categories.name                                      as nom_categorie_motif,
    communications.created_at                                  as date_premier_envoi,
    {{ date_id_from_date("communications.created_at::date") }} as date_premier_envoi_id,
    communications.source_invitation_ids                       as ids_invitations_sources,
    communications.source_notification_ids                     as ids_notifications_sources,
    communications.is_delivered,
    communications.delivery_status_email                       as statut_remise_email,
    communications.delivery_status_sms                         as statut_remise_sms,
    communications.delivery_status_postal                      as statut_remise_courrier,
    communications.failed_formats                              as canaux_en_echec,
    communications.delivered_origins                           as origines_avec_remise,
    communications.failed_origins                              as origines_en_echec
from communications
left join follow_ups
    on communications.follow_up_id = follow_ups.id
left join motif_categories
    on follow_ups.motif_category_id = motif_categories.id
