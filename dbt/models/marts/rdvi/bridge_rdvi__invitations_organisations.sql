with invitation_sources as (
    select
        invitation_id,
        unnest(source_invitation_ids) as source_invitation_id
    from {{ ref('fct_rdvi__invitations') }}
    where type = 'invitation'
),

invitations_organisations as (
    select * from {{ ref('stg_rdvi__invitations_organisations') }}
),

convocations as (
    select * from {{ ref('fct_rdvi__invitations') }}
    where type = 'convocation'
),

rdvs as (
    select * from {{ ref('stg_rdvi__rdvs') }}
)

select distinct
    invitation_sources.invitation_id,
    invitations_organisations.organisation_id
from invitation_sources
inner join invitations_organisations
    on invitation_sources.source_invitation_id = invitations_organisations.invitation_id

union all

select
    convocations.invitation_id,
    rdvs.organisation_id
from convocations
inner join rdvs
    on convocations.rdv_id = rdvs.id
where rdvs.organisation_id is not null
