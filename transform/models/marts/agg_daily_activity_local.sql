-- Indonesian earthquakes per local calendar day, in each of the three time zones: an
-- earthquake at 20:00 UTC is on the next day in all of them. Each one is placed on the clock
-- of its nearest province (dim_province.time_zone), and every zone gets a row for every day
-- from its first to its last, so a quiet day is a 0 rather than a gap.
with earthquakes as (
    select
        p.time_zone,
        -- origin_time_utc is a plain TIMESTAMP in UTC, so ::date doesn't depend on the session's
        -- TimeZone (it would for a TIMESTAMPTZ: DuckDB's default here is Asia/Jakarta).
        (e.origin_time_utc + to_hours(p.utc_offset_hours))::date as activity_date_local,
        e.event_id,
        e.magnitude
    from {{ ref('fct_earthquakes') }} as e
    join {{ ref('dim_province') }} as p using (province_code)
    where e.in_indonesia
),

days as (
    select time_zone, unnest(generate_series(first_day, last_day, interval 1 day))::date as activity_date_local
    from (
        select time_zone, min(activity_date_local) as first_day, max(activity_date_local) as last_day
        from earthquakes
        group by time_zone
    )
)

select
    d.time_zone,
    d.activity_date_local,
    count(e.event_id) as earthquakes,
    -- count(...) filter, not count_if: DuckDB's count_if returns a 128-bit integer.
    count(e.event_id) filter (where e.magnitude >= 5) as m5_plus,
    max(e.magnitude) as max_magnitude
from days as d
left join earthquakes as e using (time_zone, activity_date_local)
group by d.time_zone, d.activity_date_local
