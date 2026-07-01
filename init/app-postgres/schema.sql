-- Application metadata table. Lives in the SEPARATE application Postgres, never
-- in Temporal's own database. Created automatically on first init.
--
-- One row per event: action = 'uploaded' (a new content version) or 'archived'
-- (the file was deleted from the share and its object moved to the archive
-- bucket). version increments per filename on each upload.
CREATE TABLE IF NOT EXISTS file_transfers (
    id                 serial PRIMARY KEY,
    filename           text,
    s3_bucket          text,
    s3_key             text,
    s3_version_id      text,        -- MinIO object version id
    version            integer,     -- our per-file content version
    size_bytes         bigint,
    sha256             text,
    verified           boolean,
    source_modified_at timestamptz, -- the real file modification time (mtime)
    action             text,        -- 'uploaded' | 'archived'
    recorded_at        timestamptz  -- when this row was written
);

-- Every metadata write looks up MAX(version) for one filename; without this
-- index that is a sequential scan over the whole (append-only, ever-growing)
-- history.
CREATE INDEX IF NOT EXISTS file_transfers_filename_version_idx
    ON file_transfers (filename, version DESC);
