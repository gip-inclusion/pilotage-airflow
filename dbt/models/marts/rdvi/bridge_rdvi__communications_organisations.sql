with invitation_sources as (
    select
        id_communication,
        unnest(ids_invitations_sources) as source_invitation_id
    from {{ ref('fct_rdvi__communications') }}
    where type = 'invitation'
),

invitations_organisations as (
    select * from {{ ref('stg_rdvi__invitations_organisations') }}
),

convocations as (
    select * from {{ ref('fct_rdvi__communications') }}
    where type = 'convocation'
),

rdvs as (
    select * from {{ ref('stg_rdvi__rdvs') }}
)

select distinct
    invitation_sources.id_communication,
    invitations_organisations.organisation_id as id_organisation
from invitation_sources
inner join invitations_organisations
    on invitation_sources.source_invitation_id = invitations_organisations.invitation_id

union all

select
    convocations.id_communication,
    rdvs.organisation_id as id_organisation
from convocations
inner join rdvs
    on convocations.id_rdv = rdvs.id
where rdvs.organisation_id is not null
