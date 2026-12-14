-- Every calendar day between the first and the last loaded day should have data.
-- A gap usually means a run was skipped or a day was rejected by the raw data contract.
{{ config(severity='warn') }}
select d.date_day as missing_day
from {{ ref('dim_date') }} d
left join (select distinct service_date from {{ ref('fct_station_daily') }}) f on f.service_date = d.date_day
where f.service_date is null
