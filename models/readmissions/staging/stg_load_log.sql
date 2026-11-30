select source_id, table_name, edition, status, row_count, message, loaded_at
from {{ source('raw', '_load_log') }}
