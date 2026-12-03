with eligible_sources as (
    select * from {{ ref('stg_rdvi__notifications') }}
    where
        event = 'participation_created'
        and format in ('sms', 'email', 'postal')
),

grouped_sources as (
    select
        convocations.convocation_id,
        convocations.participation_id,
        convocations.convocation_date,
        source_ids.source_notification_id,
        count(*) over (partition by source_ids.source_notification_id) as occurrences
    from {{ ref('int_rdvi__convocations') }} as convocations
    cross join lateral unnest(convocations.source_notification_ids) as source_ids (source_notification_id)
)

select
    eligible_sources.id,
    grouped_sources.convocation_id,
    grouped_sources.source_notification_id
from eligible_sources
full outer join grouped_sources
    on eligible_sources.id = grouped_sources.source_notification_id
where
    eligible_sources.id is null
    or grouped_sources.source_notification_id is null
    or grouped_sources.occurrences != 1
    or eligible_sources.participation_id is distinct from grouped_sources.participation_id
    or eligible_sources.created_at::date is distinct from grouped_sources.convocation_date
