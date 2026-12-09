ALTER TABLE experiment_runs
    ADD COLUMN status text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'running', 'completed', 'failed')),
    ADD COLUMN summary jsonb,
    ADD COLUMN updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ADD CONSTRAINT experiment_summary_valid CHECK (
        (status = 'completed' AND summary IS NOT NULL)
        OR (status = 'failed')
        OR (status IN ('queued', 'running') AND summary IS NULL)
    );
