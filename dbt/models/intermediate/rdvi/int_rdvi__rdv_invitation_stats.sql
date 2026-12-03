with invitations as (
    select * from {{ ref('int_rdvi__invitations') }}
),

attributions as (
    select * from {{ ref('int_rdvi__invitation_rdv_attribution') }}
)

select
    attributions.rdv_id,
    count(*)                                                                 as invitations_count,
    count(*) filter (where invitations.is_delivered is true)                 as delivered_invitations_count,
    count(*) filter (where invitations.is_delivered is false)                as failed_invitations_count,
    count(*) filter (where invitations.is_delivered is null)                 as unknown_delivery_invitations_count,
    count(*) filter (where invitations.delivery_status_email = 'delivered')  as delivered_email_invitations_count,
    count(*) filter (where invitations.delivery_status_sms = 'delivered')    as delivered_sms_invitations_count,
    count(*) filter (where invitations.delivery_status_postal = 'delivered') as delivered_postal_invitations_count,
    count(distinct invitations.user_id)                                      as invited_users_count,
    count(distinct invitations.user_id) filter (
        where invitations.is_delivered is true
    )                                                                        as users_with_delivered_invitation_count
from invitations
inner join attributions
    on invitations.invitation_id = attributions.invitation_id
where attributions.rdv_id is not null
group by attributions.rdv_id
