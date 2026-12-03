with invitations as (
    select * from {{ ref('int_rdvi__invitations') }}
),

participations as (
    select * from {{ ref('stg_rdvi__participations') }}
),

rdvs as (
    select * from {{ ref('stg_rdvi__rdvs') }}
),

participation_rdvs as (
    select distinct
        participations.user_id,
        participations.follow_up_id,
        participations.rdv_id,
        participations.status as participation_status,
        case
            when
                participations.status in ('excused', 'revoked')
                and rdvs.status in ('excused', 'revoked')
                and rdvs.cancelled_at is not null
                then least(rdvs.starts_at, rdvs.cancelled_at)
            else rdvs.starts_at
        end                   as boundary_at
    from participations
    inner join rdvs
        on participations.rdv_id = rdvs.id
),

boundaries as (
    select
        candidates.user_id,
        candidates.follow_up_id,
        candidates.boundary_at,
        count(distinct candidates.rdv_id) as candidates_count,
        count(distinct candidates.rdv_id) filter (
            where candidates.participation_status in ('seen', 'noshow', 'unknown')
        )                                 as non_cancelled_count,
        min(candidates.rdv_id)            as sole_rdv_id,
        min(candidates.rdv_id) filter (
            where candidates.participation_status in ('seen', 'noshow', 'unknown')
        )                                 as sole_non_cancelled_rdv_id,
        lag(candidates.boundary_at) over (
            partition by candidates.user_id, candidates.follow_up_id
            order by candidates.boundary_at
        )                                 as previous_boundary_at
    from participation_rdvs as candidates
    where
        candidates.user_id is not null
        and candidates.follow_up_id is not null
    group by candidates.user_id, candidates.follow_up_id, candidates.boundary_at
),

available_follow_ups as (
    select distinct
        user_id,
        follow_up_id
    from boundaries
),

resolved_boundaries as (
    select
        user_id,
        follow_up_id,
        boundary_at,
        previous_boundary_at,
        case
            when non_cancelled_count = 1 then sole_non_cancelled_rdv_id
            when non_cancelled_count = 0 and candidates_count = 1 then sole_rdv_id
        end as rdv_id,
        case
            when non_cancelled_count > 1 or (non_cancelled_count = 0 and candidates_count > 1)
                then 'Impossible d''identifier un rdv_id car il y a plusieurs RDV candidats'::text
        end as rdv_attribution_comment
    from boundaries
)

select
    invitations.invitation_id,
    resolved_boundaries.rdv_id,
    case
        when resolved_boundaries.rdv_id is not null then null
        when resolved_boundaries.rdv_attribution_comment is not null then resolved_boundaries.rdv_attribution_comment
        when available_follow_ups.user_id is null then 'Aucun RDV pour cet usager et ce suivi'
        else 'Invitation envoyée après la dernière borne de RDV'
    end as rdv_attribution_comment
from invitations
left join available_follow_ups
    on
        invitations.user_id = available_follow_ups.user_id
        and invitations.follow_up_id = available_follow_ups.follow_up_id
left join resolved_boundaries
    on
        invitations.user_id = resolved_boundaries.user_id
        and invitations.follow_up_id = resolved_boundaries.follow_up_id
        and invitations.created_at <= resolved_boundaries.boundary_at
        and (
            resolved_boundaries.previous_boundary_at is null
            or invitations.created_at > resolved_boundaries.previous_boundary_at
        )
