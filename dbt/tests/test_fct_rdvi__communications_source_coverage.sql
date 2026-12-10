{{ config(tags=['rdv-insertion']) }}

with communications as (
    select * from {{ ref('fct_rdvi__communications') }}
),

expected_communications as (
    select
        invitation_id      as communication_id,
        'invitation'::text as "type"
    from {{ ref('int_rdvi__invitations') }}

    union all

    select
        convocation_id      as communication_id,
        'convocation'::text as "type"
    from {{ ref('int_rdvi__convocations') }}
)

select
    coalesce(communications.communication_id, expected_communications.communication_id) as communication_id,
    coalesce(communications.type, expected_communications.type)                         as "type"
from communications
full outer join expected_communications
    on
        communications.communication_id = expected_communications.communication_id
        and communications.type = expected_communications.type
where
    communications.communication_id is null
    or expected_communications.communication_id is null
