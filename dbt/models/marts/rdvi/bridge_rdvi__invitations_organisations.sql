with invitation_sources as (
    select
        invitation_id,
        unnest(source_invitation_ids) as source_invitation_id
    from {{ ref('fct_rdvi__invitations') }}
),

invitations_organisations as (
    select * from {{ ref('stg_rdvi__invitations_organisations') }}
)

select distinct
    invitation_sources.invitation_id,
    invitations_organisations.organisation_id
from invitation_sources
inner join invitations_organisations
    on invitation_sources.source_invitation_id = invitations_organisations.invitation_id
