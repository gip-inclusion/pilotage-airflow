{{ config(tags=['rdv-insertion']) }}

with communications as (
    select * from {{ ref('fct_rdvi__communications') }}
),

expected_communications as (
    select
        invitation_id      as id_communication,
        'invitation'::text as "type"
    from {{ ref('int_rdvi__invitations') }}

    union all

    select
        convocation_id      as id_communication,
        'convocation'::text as "type"
    from {{ ref('int_rdvi__convocations') }}
)

select
    coalesce(communications.id_communication, expected_communications.id_communication) as id_communication,
    coalesce(communications.type, expected_communications.type)                         as "type"
from communications
full outer join expected_communications
    on
        communications.id_communication = expected_communications.id_communication
        and communications.type = expected_communications.type
where
    communications.id_communication is null
    or expected_communications.id_communication is null
