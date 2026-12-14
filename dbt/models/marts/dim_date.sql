-- One row per calendar day covered by the data, with the day type used everywhere else.
with bounds as (
    select min(service_date) as first_day, max(service_date) as last_day
    from {{ ref('stg_card_subway_stats') }}
),

spine as (
    select unnest(generate_series(first_day, last_day, interval 1 day))::date as date_day
    from bounds
),

holidays as (
    -- some dates carry two names (e.g. a substitute holiday); keep one row per date
    select holiday_date::date as holiday_date, string_agg(holiday_name, ', ') as holiday_name
    from {{ ref('kr_public_holidays') }}
    group by 1
)

select
    s.date_day,
    year(s.date_day)                                    as year,
    month(s.date_day)                                   as month,
    weekofyear(s.date_day)                              as iso_week,
    isodow(s.date_day)                                  as iso_day_of_week,   -- 1 = Monday
    strftime(s.date_day, '%a')                          as day_name,
    isodow(s.date_day) >= 6                             as is_weekend,
    h.holiday_name,
    h.holiday_name is not null                          as is_holiday,
    case
        when h.holiday_name is not null then 'holiday'
        when isodow(s.date_day) >= 6 then 'weekend'
        else 'weekday'
    end                                                 as day_type
from spine s
left join holidays h on h.holiday_date = s.date_day
