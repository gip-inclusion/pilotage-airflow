select date_jour
from {{ ref('dim_date') }}
where date_jour is not null
