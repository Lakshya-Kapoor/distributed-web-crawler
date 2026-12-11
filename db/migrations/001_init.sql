-- Initial schema. See docs/ARCHITECTURE.md §4.

CREATE TABLE submissions (
    id            uuid PRIMARY KEY,
    created_at    timestamptz NOT NULL DEFAULT now(),
    total_urls    integer     NOT NULL,
    invalid_urls  integer     NOT NULL DEFAULT 0,
    accepted      integer     NOT NULL DEFAULT 0,
    duplicates    integer     NOT NULL DEFAULT 0,
    max_depth     smallint    NOT NULL DEFAULT 0,
    chunks_total  integer     NOT NULL,
    chunks_done   integer     NOT NULL DEFAULT 0,
    status        text        NOT NULL DEFAULT 'RECEIVED' CHECK (status IN ('RECEIVED', 'REGISTERED'))
);

-- Makes registration of a redelivered submission chunk a no-op.
CREATE TABLE submission_chunks (
    submission_id uuid    NOT NULL REFERENCES submissions (id) ON DELETE CASCADE,
    chunk_no      integer NOT NULL,
    processed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (submission_id, chunk_no)
);

CREATE TABLE crawl_jobs (
    id               bigserial PRIMARY KEY,
    url              text        NOT NULL,
    normalized_url   text        NOT NULL,
    url_hash         char(64)    NOT NULL,
    domain           text        NOT NULL,
    status           text        NOT NULL DEFAULT 'QUEUED'
                     CHECK (status IN ('QUEUED', 'PROCESSING', 'COMPLETED', 'FAILED', 'SKIPPED')),
    attempts         smallint    NOT NULL DEFAULT 0,
    max_attempts     smallint    NOT NULL DEFAULT 3,
    depth            smallint    NOT NULL DEFAULT 0,
    max_depth        smallint    NOT NULL DEFAULT 0,
    submission_id    uuid        REFERENCES submissions (id) ON DELETE SET NULL,
    parent_job_id    bigint      REFERENCES crawl_jobs (id) ON DELETE SET NULL,
    available_at     timestamptz NOT NULL DEFAULT now(),
    enqueued_at      timestamptz,
    worker_id        text,
    lease_token      uuid,
    lease_expires_at timestamptz,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    started_at       timestamptz,
    finished_at      timestamptz,
    CONSTRAINT crawl_jobs_url_hash_key UNIQUE (url_hash)
);

CREATE INDEX crawl_jobs_relay_idx   ON crawl_jobs (available_at) WHERE status = 'QUEUED' AND enqueued_at IS NULL;
CREATE INDEX crawl_jobs_stuck_idx   ON crawl_jobs (enqueued_at)  WHERE status = 'QUEUED' AND enqueued_at IS NOT NULL;
CREATE INDEX crawl_jobs_reaper_idx  ON crawl_jobs (lease_expires_at) WHERE status = 'PROCESSING';
CREATE INDEX crawl_jobs_status_idx  ON crawl_jobs (status, finished_at);
CREATE INDEX crawl_jobs_finished_idx ON crawl_jobs (finished_at) WHERE finished_at IS NOT NULL;
CREATE INDEX crawl_jobs_domain_idx  ON crawl_jobs (domain);
CREATE INDEX crawl_jobs_submission_idx ON crawl_jobs (submission_id);

CREATE TABLE crawl_results (
    job_id           bigint PRIMARY KEY REFERENCES crawl_jobs (id) ON DELETE CASCADE,
    final_url        text,
    http_status      smallint,
    content_type     text,
    content_length   integer,
    title            text,
    meta_description text,
    canonical_url    text,
    language         text,
    meta             jsonb       NOT NULL DEFAULT '{}'::jsonb,
    links            jsonb       NOT NULL DEFAULT '[]'::jsonb,
    links_count      integer     NOT NULL DEFAULT 0,
    links_published  boolean     NOT NULL DEFAULT true,
    fetch_ms         integer,
    worker_id        text,
    fetched_at       timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX crawl_results_unpublished_idx ON crawl_results (fetched_at) WHERE NOT links_published;

CREATE TABLE domains (
    domain            text PRIMARY KEY,
    robots_txt        text,
    robots_fetched_at timestamptz,
    crawl_delay_ms    integer     NOT NULL DEFAULT 1000,
    next_allowed_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE workers (
    worker_id      text PRIMARY KEY,
    pod_name       text        NOT NULL,
    version        text,
    started_at     timestamptz NOT NULL DEFAULT now(),
    last_seen      timestamptz NOT NULL DEFAULT now(),
    jobs_completed integer     NOT NULL DEFAULT 0,
    jobs_failed    integer     NOT NULL DEFAULT 0,
    in_flight      integer     NOT NULL DEFAULT 0,
    status         text        NOT NULL DEFAULT 'RUNNING' CHECK (status IN ('RUNNING', 'DRAINING', 'STOPPED'))
);

CREATE FUNCTION touch_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END $$;

CREATE TRIGGER crawl_jobs_touch BEFORE UPDATE ON crawl_jobs
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
