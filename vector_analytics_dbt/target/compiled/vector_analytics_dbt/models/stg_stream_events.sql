with source as (
    select * from "vector_db"."main"."raw_stream_events"
),

cleaned as (
    select
        event_id,
        trim(action) as action_type,
        timestamp as event_timestamp,
        current_timestamp as loaded_at
    from source
)

select * from cleaned