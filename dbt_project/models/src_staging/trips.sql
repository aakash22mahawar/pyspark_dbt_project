select * 
from {{ source('silver_source', 'silver_trips') }}