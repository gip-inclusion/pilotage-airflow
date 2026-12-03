with notifications as (
    select * from {{ ref('stg_rdvi__notifications') }}
),

participations as (
    select * from {{ ref('stg_rdvi__participations') }}
),

eligible_notifications as (
    select
        id,
        participation_id,
        created_at,
        created_at::date as convocation_date,
        format,
        case
            -- A generated letter never confirms delivery or failure.
            when format = 'postal' then null::boolean
            else delivery_status = 'delivered'
        end              as is_delivered
    from notifications
    where
        event = 'participation_created'
        and format in ('sms', 'email', 'postal')
),

grouped_notifications as (
    select
        {{ dbt_utils.generate_surrogate_key(['participation_id', 'convocation_date']) }} as convocation_id,
        participation_id,
        convocation_date,
        min(created_at)                                                                  as created_at,
        array_agg(id order by id)                                                        as source_notification_ids,
        case
            when bool_or(is_delivered) then true
            when bool_and(is_delivered is false) then false
        end                                                                              as is_delivered,
        {% for channel in ['email', 'sms', 'postal'] %}
            case
                when count(*) filter (where format = '{{ channel }}') = 0 then 'not_sent'
                when count(*) filter (where format = '{{ channel }}' and is_delivered) > 0 then 'delivered'
                when
                    count(*) filter (where format = '{{ channel }}' and is_delivered is false)
                    = count(*) filter (where format = '{{ channel }}')
                    then 'failed'
                else 'unknown'
            end                                                                          as delivery_status_{{ channel }},
        {% endfor %}
        array_remove(array[
            {% for channel in ['email', 'sms'] %}
                case
                    when
                        count(*) filter (where format = '{{ channel }}') > 0
                        and count(*) filter (where format = '{{ channel }}' and is_delivered is false)
                        = count(*) filter (where format = '{{ channel }}')
                        then '{{ channel }}'::text
                end{% if not loop.last %},{% endif %}
            {% endfor %}
        ], null)                                                                         as failed_formats
    from eligible_notifications
    group by participation_id, convocation_date
)

select
    grouped_notifications.*,
    participations.user_id,
    participations.follow_up_id,
    participations.rdv_id
from grouped_notifications
left join participations
    on grouped_notifications.participation_id = participations.id
