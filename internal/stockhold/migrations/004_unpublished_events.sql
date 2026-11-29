CREATE INDEX IF NOT EXISTS outbox_unpublished_aggregate_seq_idx
    ON outbox_events (aggregate_key, aggregate_seq)
    WHERE published_at IS NULL;
