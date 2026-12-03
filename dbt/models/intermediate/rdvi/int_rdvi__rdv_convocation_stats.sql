with convocations as (
    select * from {{ ref('int_rdvi__convocations') }}
)

select
    rdv_id,
    true                          as has_convocation,
    bool_or(is_delivered is true) as has_delivered_convocation
from convocations
where rdv_id is not null
group by rdv_id
