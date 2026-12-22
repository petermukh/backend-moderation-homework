ALTER TABLE items RENAME TO advertisements;

-- Existing queued events can use their event_id for correlation.
ALTER TABLE outbox ADD COLUMN trace_id varchar(64);
UPDATE outbox SET trace_id = event_id::text;
ALTER TABLE outbox ALTER COLUMN trace_id SET NOT NULL;

CREATE INDEX outbox_published_idx ON outbox (published_at) WHERE published_at IS NOT NULL;
CREATE INDEX processed_events_age_idx ON processed_events (processed_at);
