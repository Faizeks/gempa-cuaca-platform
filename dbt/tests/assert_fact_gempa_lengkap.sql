-- Setiap gempa di silver harus ada di fact_gempa (mencegah baris terlewat oleh model incremental).
-- Test gagal jika query ini mengembalikan baris.
select s.sumber, s.sumber_event_id
from {{ source('silver', 'gempa') }} as s
left join {{ ref('fact_gempa') }} as g
    on g.sumber = s.sumber
   and g.sumber_event_id = s.sumber_event_id
where g.sumber_event_id is null
