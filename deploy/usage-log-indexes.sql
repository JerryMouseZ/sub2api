-- Run with psql -X -f deploy/usage-log-indexes.sql. With no variables this is
-- a read-only report. No application migration calls this script.
-- On a reviewed installation, use -v action=retire_model OR retire_subscription
-- for ONE eligible index. Rebuild with restore_model or restore_subscription.
-- Never run inside a transaction. Do not run during other index maintenance.
\set ON_ERROR_STOP on
\if :{?action}
\else
  \set action audit
\endif

SELECT current_database() AS database_name, stats_reset AS database_stats_reset
FROM pg_stat_database WHERE datname=current_database();

SELECT s.indexrelname, pg_size_pretty(pg_relation_size(s.indexrelid)) AS size,
       s.idx_scan, i.indisunique, i.indisprimary,
       pg_get_indexdef(i.indexrelid) AS definition
FROM pg_stat_user_indexes s JOIN pg_index i USING (indexrelid)
WHERE s.relid = 'public.usage_logs'::regclass
ORDER BY s.idx_scan, pg_relation_size(s.indexrelid) DESC;

-- Only the two original, unmodified, single-key B-trees have an unconditional
-- (same_key, created_at) counterpart. A partial index does not qualify.
-- The absence of scans is necessary but cannot establish a full usage cycle.
WITH candidates(label,key_col,short_name,cover_name) AS (
  VALUES ('model','model','idx_usage_logs_model','idx_usage_logs_model_created_at'),
         ('subscription','subscription_id','idx_usage_logs_subscription_id','idx_usage_logs_sub_created')
), safe AS (
  SELECT p.*,
         a.attnum AS pos, ts.attnum AS time_pos,
         to_regclass(format('public.%I',p.short_name)) AS short_oid,
         to_regclass(format('public.%I',p.cover_name)) AS cover_oid
    FROM candidates p
    JOIN pg_attribute a ON a.attrelid='public.usage_logs'::regclass
      AND a.attname=p.key_col AND NOT a.attisdropped
    JOIN pg_attribute ts ON ts.attrelid=a.attrelid
      AND ts.attname='created_at' AND NOT ts.attisdropped
), ordinary AS (
  SELECT i.*, s.idx_scan
    FROM pg_index i
    JOIN pg_stat_user_indexes s ON s.indexrelid=i.indexrelid
    JOIN pg_class rel ON rel.oid=i.indexrelid AND rel.relkind='i' AND NOT rel.relispartition
    JOIN pg_am am ON am.oid=rel.relam AND am.amname='btree'
    JOIN pg_opclass op ON op.oid=i.indclass[0] AND op.opcdefault
    JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
   WHERE i.indrelid='public.usage_logs'::regclass
     AND i.indisvalid AND i.indisready AND i.indislive
     AND NOT (i.indisprimary OR i.indisunique OR i.indisexclusion OR i.indisreplident OR i.indisclustered)
     AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indnatts=i.indnkeyatts
     AND i.indoption[0]=0 AND i.indcollation[0]=a.attcollation
     AND NOT EXISTS (SELECT FROM pg_constraint c WHERE c.conindid=i.indexrelid)
     AND NOT EXISTS (SELECT FROM pg_depend d WHERE d.classid='pg_class'::regclass
                       AND d.objid=i.indexrelid AND d.deptype='e')
), checked AS (
  SELECT p.*,
         coalesce(old.indnkeyatts=1 AND old.indkey[0]=p.pos AND old.idx_scan=0
             AND alt.indnkeyatts=2 AND alt.indkey[0]=p.pos AND alt.indkey[1]=p.time_pos
             AND old.indclass[0]=alt.indclass[0]
             AND old.indcollation[0]=alt.indcollation[0],false) AS eligible
    FROM safe p
    LEFT JOIN ordinary old ON old.indexrelid=p.short_oid
    LEFT JOIN ordinary alt ON alt.indexrelid=p.cover_oid
)
SELECT coalesce(bool_or(eligible) FILTER (WHERE label='model'),false) AS can_retire_model,
       coalesce(bool_or(eligible) FILTER (WHERE label='subscription'),false) AS can_retire_subscription,
       coalesce(bool_or(short_oid IS NULL) FILTER (WHERE label='model'),false) AS missing_model,
       coalesce(bool_or(short_oid IS NULL) FILTER (WHERE label='subscription'),false) AS missing_subscription
  FROM checked \gset
\echo 'eligible model=' :can_retire_model ' subscription=' :can_retire_subscription

SELECT :'action'='audit' AS audit_only,
       :'action'='retire_model' AND :'can_retire_model'::boolean AS retire_model,
       :'action'='retire_subscription' AND :'can_retire_subscription'::boolean AS retire_subscription,
       :'action'='restore_model' AND :'missing_model'::boolean AS restore_model,
       :'action'='restore_subscription' AND :'missing_subscription'::boolean AS restore_subscription
\gset
\if :audit_only
  \echo 'Audit only. Confirm coverage of reporting and reconciliation workloads before retiring either index.'
\else
  SET lock_timeout='3s';
  \if :retire_model
    DROP INDEX CONCURRENTLY IF EXISTS public.idx_usage_logs_model;
  \elif :retire_subscription
    DROP INDEX CONCURRENTLY IF EXISTS public.idx_usage_logs_subscription_id;
  \elif :restore_model
    CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_usage_logs_model ON public.usage_logs(model);
  \elif :restore_subscription
    CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_usage_logs_subscription_id ON public.usage_logs(subscription_id);
  \else
    \echo 'No change. Ineligible, already in target state, or unrecognized action.'
  \endif
  RESET lock_timeout;
\endif
