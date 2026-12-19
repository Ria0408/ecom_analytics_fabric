-- Grain: one row per calendar day (1000 days from 2026-01-01).
-- Uses a digit cross-join as the date spine (no recursive CTE / dbt_utils needed).

with digits as (
    select 0 as n union all select 1 union all select 2 union all select 3 union all select 4
    union all select 5 union all select 6 union all select 7 union all select 8 union all select 9
),

spine as (
    select dateadd(day, a.n + 10 * b.n + 100 * c.n, cast('2026-01-01' as date)) as date_day
    from digits a cross join digits b cross join digits c
),

enriched as (
    select
        date_day,
        datediff(day, cast('2000-01-03' as date), date_day) % 7 as dow0   -- 0 = Monday
    from spine
)

select
    cast(year(date_day) * 10000 + month(date_day) * 100 + day(date_day) as int) as date_key,
    date_day,
    year(date_day)                  as year_number,
    datepart(quarter, date_day)     as quarter_number,
    month(date_day)                 as month_number,
    case month(date_day)
        when 1 then 'January'  when 2 then 'February' when 3 then 'March'
        when 4 then 'April'    when 5 then 'May'      when 6 then 'June'
        when 7 then 'July'     when 8 then 'August'   when 9 then 'September'
        when 10 then 'October' when 11 then 'November' else 'December'
    end                             as month_name,
    day(date_day)                   as day_of_month,
    dow0 + 1                        as day_of_week_number,                 -- 1 = Monday
    case dow0
        when 0 then 'Monday'  when 1 then 'Tuesday'  when 2 then 'Wednesday'
        when 3 then 'Thursday' when 4 then 'Friday'  when 5 then 'Saturday'
        else 'Sunday'
    end                             as day_name,
    case when dow0 >= 5 then 1 else 0 end as is_weekend
from enriched
