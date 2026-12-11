-- offset pagination is not supported
select row_id, updated_at
from gold.awards
order by row_id
limit 1000 offset 5000 -- expect
