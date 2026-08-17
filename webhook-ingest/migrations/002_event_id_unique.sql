-- event_id is the provider's stable delivery key. Uniqueness is what makes
-- concurrent redeliveries safe; a plain index is not enough.
DROP INDEX IF EXISTS idx_events_event_id;
ALTER TABLE events ADD CONSTRAINT events_event_id_key UNIQUE (event_id);
