BEGIN IMMEDIATE;

CREATE TABLE sessions (
    session_id TEXT PRIMARY KEY NOT NULL,
    device_id TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    synthetic INTEGER NOT NULL CHECK (synthetic IN (0, 1)),
    os_version TEXT NOT NULL,
    preset_version TEXT,
    schema_version TEXT NOT NULL,
    app_version TEXT NOT NULL
);

CREATE TABLE configuration_snapshots (
    session_id TEXT PRIMARY KEY NOT NULL REFERENCES sessions,
    config_json TEXT NOT NULL
);

CREATE TABLE targets (
    session_id TEXT NOT NULL REFERENCES sessions,
    target_id TEXT NOT NULL,
    PRIMARY KEY (session_id, target_id)
);

CREATE TABLE attempts (
    session_id TEXT NOT NULL,
    sequence INTEGER NOT NULL CHECK (sequence > 0),
    target_id TEXT NOT NULL,
    scheduled_utc TEXT NOT NULL,
    probe_id TEXT NOT NULL,
    probe_version TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt > 0),
    retry_of_sequence INTEGER CHECK (retry_of_sequence < sequence),
    outcome TEXT NOT NULL,
    last_stage TEXT NOT NULL,
    start_utc TEXT,
    finish_utc TEXT,
    duration_ms INTEGER CHECK (duration_ms >= 0),
    lateness_ms INTEGER CHECK (lateness_ms >= 0),
    flags TEXT NOT NULL,
    arm TEXT NOT NULL,
    selected_ip TEXT,
    family INTEGER CHECK (family IN (4, 6)),
    interface TEXT,
    connection_id TEXT,
    reused INTEGER CHECK (reused IN (0, 1)),
    idle_ms INTEGER CHECK (idle_ms >= 0),
    PRIMARY KEY (session_id, sequence),
    FOREIGN KEY (session_id, target_id) REFERENCES targets,
    FOREIGN KEY (session_id, retry_of_sequence) REFERENCES attempts
);
CREATE INDEX session_time ON attempts (session_id, scheduled_utc);
CREATE INDEX target_time ON attempts (target_id, scheduled_utc);

CREATE TABLE metric_values (
    session_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0),
    metric_id TEXT NOT NULL,
    unit TEXT NOT NULL,
    -- No type affinity preserves the original integer, real or NULL.
    value CHECK (typeof(value) IN ('integer', 'real', 'null')),
    PRIMARY KEY (session_id, sequence, metric_id),
    UNIQUE (session_id, sequence, position),
    FOREIGN KEY (session_id, sequence) REFERENCES attempts
);

CREATE TABLE markers (
    marker_id INTEGER PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions,
    created_utc TEXT NOT NULL,
    note TEXT NOT NULL
);

CREATE TABLE capabilities (
    session_id TEXT NOT NULL REFERENCES sessions,
    probe_id TEXT NOT NULL,
    available INTEGER NOT NULL CHECK (available IN (0, 1)),
    reason TEXT,
    PRIMARY KEY (session_id, probe_id)
);

CREATE TABLE events (
    event_id INTEGER PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions,
    occurred_utc TEXT NOT NULL,
    kind TEXT NOT NULL,
    details_json TEXT NOT NULL
);

PRAGMA application_id = 0x434F4D4E;
PRAGMA user_version = 1;
COMMIT;
