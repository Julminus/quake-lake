-- The 38 provinces, with the reference points silver measures distance to, and the time zone
-- their clocks keep (WIB = UTC+7, WITA = UTC+8, WIT = UTC+9; Indonesia has no daylight time).
select
    p.province_code,
    p.province,
    r.region,
    r.time_zone,
    case r.time_zone when 'WIB' then 7 when 'WITA' then 8 when 'WIT' then 9 end as utc_offset_hours,
    count(*) as reference_points,
    round(avg(p.latitude), 4) as mean_latitude,
    round(avg(p.longitude), 4) as mean_longitude
from {{ ref('stg_reference__provinces') }} as p
left join {{ ref('province_regions') }} as r on r.province_code = p.province_code
group by p.province_code, p.province, r.region, r.time_zone
