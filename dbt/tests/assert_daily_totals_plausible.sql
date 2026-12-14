-- Network-wide sanity: Seoul subway moves millions of people a day, and over a whole
-- day almost everyone who taps in also taps out somewhere. Large imbalances or
-- implausible totals point to unit errors or missing lines.
{{ config(severity='warn') }}
select service_date, boardings, alightings
from {{ ref('mart_daily_summary') }}
where boardings not between 1000000 and 15000000
   or abs(boardings - alightings) > 0.15 * boardings
