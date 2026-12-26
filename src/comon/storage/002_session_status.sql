BEGIN IMMEDIATE;

ALTER TABLE sessions ADD COLUMN status TEXT NOT NULL DEFAULT 'unknown'
    CHECK (status IN ('unknown', 'recording', 'completed', 'interrupted'));

PRAGMA user_version = 2;
COMMIT;
