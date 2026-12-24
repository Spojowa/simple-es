--liquibase formatted sql

-- Parameters, set by PostgresSchema or by the changelog that includes this one:
--   es.tables  prefix of every table, including the schema if there is one, e.g. "es_" or "events.es_"
--   es.prefix  the same without the schema, used in index names

--changeset simple-es:1-events
CREATE SEQUENCE ${es.tables}position_seq;

CREATE TABLE ${es.tables}stream (
    stream_id      UUID        PRIMARY KEY,
    aggregate_type TEXT        NOT NULL,
    version        BIGINT      NOT NULL,
    generation     INT         NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ${es.prefix}stream_type_idx ON ${es.tables}stream (aggregate_type, stream_id);

CREATE TABLE ${es.tables}event (
    stream_id      UUID        NOT NULL REFERENCES ${es.tables}stream (stream_id),
    version        BIGINT      NOT NULL,
    position       BIGINT      NOT NULL,
    event_type     TEXT        NOT NULL,
    schema_version INT         NOT NULL,
    recorded_at    TIMESTAMPTZ NOT NULL,
    metadata       JSONB       NOT NULL,
    payload        JSONB       NOT NULL,
    PRIMARY KEY (stream_id, version)
);
CREATE UNIQUE INDEX ${es.prefix}event_position_idx ON ${es.tables}event (position);

-- Original events of streams whose history was replaced.
CREATE TABLE ${es.tables}event_archive (
    stream_id      UUID        NOT NULL,
    generation     INT         NOT NULL,
    version        BIGINT      NOT NULL,
    position       BIGINT      NOT NULL,
    event_type     TEXT        NOT NULL,
    schema_version INT         NOT NULL,
    recorded_at    TIMESTAMPTZ NOT NULL,
    metadata       JSONB       NOT NULL,
    payload        JSONB       NOT NULL,
    archived_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (stream_id, generation, version)
);

CREATE TABLE ${es.tables}snapshot (
    stream_id      UUID        PRIMARY KEY REFERENCES ${es.tables}stream (stream_id),
    version        BIGINT      NOT NULL,
    generation     INT         NOT NULL,
    schema_version INT         NOT NULL,
    payload        JSONB       NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE ${es.tables}store_state (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    state     TEXT    NOT NULL
);
INSERT INTO ${es.tables}store_state (state) VALUES ('ACTIVE');
--rollback DROP TABLE ${es.tables}store_state, ${es.tables}snapshot, ${es.tables}event_archive, ${es.tables}event, ${es.tables}stream; DROP SEQUENCE ${es.tables}position_seq;

--changeset simple-es:2-projections
CREATE TABLE ${es.tables}projection (
    projection_id   INT         GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name            TEXT        NOT NULL,
    version         INT         NOT NULL,
    aggregate_types TEXT[]      NOT NULL,
    rollout         TEXT        NOT NULL,
    state           TEXT        NOT NULL,
    paused          BOOLEAN     NOT NULL DEFAULT FALSE,
    start_position  BIGINT,
    end_position    BIGINT,
    backfill_cursor UUID,
    backfilled_at   TIMESTAMPTZ,
    registered_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (name, version)
);
CREATE UNIQUE INDEX ${es.prefix}projection_live_idx ON ${es.tables}projection (name) WHERE state = 'LIVE';

CREATE TABLE ${es.tables}projection_progress (
    projection_id INT         NOT NULL,
    stream_id     UUID        NOT NULL,
    version       BIGINT      NOT NULL,
    generation    INT         NOT NULL,
    failures      INT         NOT NULL DEFAULT 0,
    failed_at     TIMESTAMPTZ,
    last_error    TEXT,
    PRIMARY KEY (projection_id, stream_id)
);
CREATE INDEX ${es.prefix}projection_progress_stream_idx ON ${es.tables}projection_progress (stream_id);
CREATE INDEX ${es.prefix}projection_progress_failed_idx ON ${es.tables}projection_progress (projection_id) WHERE failures > 0;

-- Insert-only for writers: they never touch a row that a worker has locked, so projections cannot slow down
-- appends. Several rows for one stream are handled together.
CREATE TABLE ${es.tables}projection_queue (
    task_id       BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    projection_id INT         NOT NULL,
    stream_id     UUID        NOT NULL,
    priority      SMALLINT    NOT NULL,
    available_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    enqueued_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ${es.prefix}projection_queue_due_idx ON ${es.tables}projection_queue (projection_id, priority, available_at, task_id);
CREATE INDEX ${es.prefix}projection_queue_stream_idx ON ${es.tables}projection_queue (stream_id, projection_id);
--rollback DROP TABLE ${es.tables}projection_queue, ${es.tables}projection_progress, ${es.tables}projection;

--changeset simple-es:3-event-ids
-- The defaults stay, because instances of an older version do not fill the column while they are being replaced.
ALTER TABLE ${es.tables}event ADD COLUMN event_id UUID NOT NULL DEFAULT gen_random_uuid();
ALTER TABLE ${es.tables}event_archive ADD COLUMN event_id UUID NOT NULL DEFAULT gen_random_uuid();
CREATE INDEX IF NOT EXISTS ${es.prefix}event_id_idx ON ${es.tables}event (event_id);
CREATE INDEX IF NOT EXISTS ${es.prefix}event_type_idx ON ${es.tables}event (event_type, schema_version, position);
CREATE INDEX IF NOT EXISTS ${es.prefix}event_time_idx ON ${es.tables}event USING brin (recorded_at);
CREATE INDEX IF NOT EXISTS ${es.prefix}event_correlation_idx ON ${es.tables}event ((metadata ->> 'correlation-id'), position)
    WHERE metadata ->> 'correlation-id' IS NOT NULL;
CREATE INDEX IF NOT EXISTS ${es.prefix}event_command_idx ON ${es.tables}event (stream_id, (metadata ->> 'command-id'))
    WHERE metadata ->> 'command-id' IS NOT NULL;
CREATE INDEX IF NOT EXISTS ${es.prefix}event_source_idx ON ${es.tables}event ((metadata ->> 'source-stream'))
    WHERE metadata ->> 'source-stream' IS NOT NULL;
-- Without the column the remaining indexes do no harm, so a rollback leaves them.
--rollback ALTER TABLE ${es.tables}event DROP COLUMN event_id; ALTER TABLE ${es.tables}event_archive DROP COLUMN event_id;

--changeset simple-es:4-administration
CREATE INDEX IF NOT EXISTS ${es.prefix}stream_created_idx ON ${es.tables}stream (created_at, stream_id);
CREATE TABLE ${es.tables}admin_log (
    entry_id    BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    username    TEXT        NOT NULL,
    action      TEXT        NOT NULL,
    target      TEXT        NOT NULL,
    error       TEXT
);
--rollback DROP TABLE ${es.tables}admin_log;
