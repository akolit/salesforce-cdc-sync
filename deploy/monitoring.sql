-- Lag per topic: alert when minutes_since_checkpoint > 15 (keepalives refresh it every ~270 s even when idle).
SELECT topic,
       round(extract(epoch FROM now() - updated_at) / 60, 1)     AS minutes_since_checkpoint,
       round(extract(epoch FROM updated_at - last_event_ts), 1)  AS last_batch_lag_seconds,
       events_total
FROM salesforce.sf_sync_checkpoint
ORDER BY topic;

-- Anything here needs attention: events that could not be applied.
SELECT id, created_at, entity, record_ids, left(error, 200) AS error FROM salesforce.sf_dead_letter ORDER BY id DESC LIMIT 20;

-- Re-reads waiting or failing (attempts > 0 means it is retrying with backoff).
SELECT sobject, since, reason, attempts, next_attempt_at, left(last_error, 200) AS last_error FROM salesforce.sf_repair_queue;

-- Load state per object. An object of your topics that is missing here was never loaded:
-- run `sfsync bootstrap --object <name>`. "loading" for a long time means an interrupted load.
SELECT sobject, state, rows, started_at, loaded_at, updated_at FROM salesforce.sf_object_state ORDER BY sobject;
