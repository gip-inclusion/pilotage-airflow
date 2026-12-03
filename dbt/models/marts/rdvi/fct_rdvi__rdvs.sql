with rdvs as (
    select * from {{ ref('stg_rdvi__rdvs') }}
),

motifs as (
    select * from {{ ref('stg_rdvi__motifs') }}
),

motif_categories as (
    select * from {{ ref('stg_rdvi__motif_categories') }}
),

participations as (
    select * from {{ ref('stg_rdvi__participations') }}
),

invitation_stats as (
    select * from {{ ref('int_rdvi__rdv_invitation_stats') }}
),

convocation_stats as (
    select * from {{ ref('int_rdvi__rdv_convocation_stats') }}
),

participation_counts as (
    select
        rdv_id,
        count(*)                                as participants_count,
        count(*) filter (where status = 'seen') as attended_users_count
    from participations
    group by rdv_id
)

select
    rdvs.id                                                             as rdv_id,
    rdvs.starts_at,
    rdvs.time_zone,
    case
        when rdvs.status is null or rdvs.status = 'unknown' then 'Non renseigné'
        when rdvs.status = 'seen' then 'Honoré'
        when rdvs.status = 'excused' then 'Annulé par l’usager'
        when rdvs.status = 'revoked' then 'Annulé par le service'
        when rdvs.status = 'noshow' then 'Absence non excusée'
    end                                                                 as status,
    rdvs.cancelled_at,
    rdvs.created_at,
    {{ date_id_from_date("rdvs.created_at::date") }}                    as created_date_id,
    rdvs.created_by,
    rdvs.organisation_id,
    rdvs.motif_id,
    motifs.motif_category_id,
    motif_categories.name                                               as motif_category_name,
    motifs.collectif                                                    as is_collective,
    coalesce(participation_counts.participants_count, 0)                as participants_count,
    coalesce(participation_counts.attended_users_count, 0)              as attended_users_count,
    coalesce(invitation_stats.invitations_count, 0)                     as invitations_count,
    coalesce(invitation_stats.delivered_invitations_count, 0)           as delivered_invitations_count,
    coalesce(invitation_stats.failed_invitations_count, 0)              as failed_invitations_count,
    coalesce(invitation_stats.unknown_delivery_invitations_count, 0)    as unknown_delivery_invitations_count,
    coalesce(invitation_stats.delivered_email_invitations_count, 0)     as delivered_email_invitations_count,
    coalesce(invitation_stats.delivered_sms_invitations_count, 0)       as delivered_sms_invitations_count,
    coalesce(invitation_stats.delivered_postal_invitations_count, 0)    as delivered_postal_invitations_count,
    coalesce(invitation_stats.invited_users_count, 0)                   as invited_users_count,
    coalesce(invitation_stats.users_with_delivered_invitation_count, 0) as users_with_delivered_invitation_count,
    coalesce(convocation_stats.has_convocation, false)                  as has_convocation,
    coalesce(convocation_stats.has_delivered_convocation, false)        as has_delivered_convocation
from rdvs
left join motifs
    on rdvs.motif_id = motifs.id
left join motif_categories
    on motifs.motif_category_id = motif_categories.id
left join participation_counts
    on rdvs.id = participation_counts.rdv_id
left join invitation_stats
    on rdvs.id = invitation_stats.rdv_id
left join convocation_stats
    on rdvs.id = convocation_stats.rdv_id
