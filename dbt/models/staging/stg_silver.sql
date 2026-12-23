-- Silver, as dbt sees it.
--
-- A view, not a table: this copies nothing. `delta_scan` honours the transaction log, so
-- dbt reads exactly the files Delta says are current -- the same rows Spark's batch job
-- reads, from the same place, at the same moment.
--
-- Globbing `dt=*/*.parquet` would be shorter and would silently include every superseded
-- file a `replaceWhere` rewrite left behind. On this project's gold table that was 160
-- rows against a true 16. See docs/DECISIONS.md.

select *
from delta_scan('{{ var("lake") }}/silver/observations')
