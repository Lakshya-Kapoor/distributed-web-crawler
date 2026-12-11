import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useParams } from "react-router-dom";

import { api } from "../api";
import { ErrorNote, Panel, StatusBadge } from "../components";
import { durationMs, formatNumber, formatTime } from "../format";

export default function JobDetail() {
  const id = Number(useParams().id);
  const qc = useQueryClient();
  const { data: job, error } = useQuery({ queryKey: ["job", id], queryFn: () => api.job(id) });
  const retry = useMutation({ mutationFn: () => api.retry(id), onSuccess: () => qc.invalidateQueries({ queryKey: ["job", id] }) });

  if (error) return <ErrorNote error={error} />;
  if (!job) return <p className="muted">Loading…</p>;

  return (
    <div className="stack">
      <p>
        <Link to="/jobs">← All jobs</Link>
      </p>
      <Panel
        title={`Job #${job.id}`}
        actions={
          <span className="row">
            <StatusBadge status={job.status} />
            {(job.status === "FAILED" || job.status === "SKIPPED") && (
              <button onClick={() => retry.mutate()} disabled={retry.isPending}>Retry</button>
            )}
          </span>
        }
      >
        <ErrorNote error={retry.error} />
        <dl className="kv">
          <dt>URL</dt>
          <dd className="url-full">
            <a href={job.normalized_url} target="_blank" rel="noreferrer noopener">{job.normalized_url}</a>
          </dd>
          {job.url !== job.normalized_url && (
            <>
              <dt>As submitted</dt>
              <dd className="url-full mono small">{job.url}</dd>
            </>
          )}
          <dt>Title</dt>
          <dd>{job.title ?? "—"}</dd>
          <dt>Description</dt>
          <dd>{job.meta_description ?? "—"}</dd>
          <dt>HTTP status</dt>
          <dd>{job.http_status ?? "—"}</dd>
          <dt>Final URL</dt>
          <dd className="url-full mono small">{job.final_url ?? "—"}</dd>
          <dt>Content</dt>
          <dd>{job.content_type ? `${job.content_type} · ${formatNumber(job.content_length)} bytes` : "—"}</dd>
          <dt>Language / canonical</dt>
          <dd>{job.language ?? "—"} · <span className="mono small">{job.canonical_url ?? "—"}</span></dd>
          <dt>Attempts</dt>
          <dd>{job.attempts} / {job.max_attempts}</dd>
          <dt>Last error</dt>
          <dd className="mono small">{job.last_error ?? "—"}</dd>
          <dt>Worker</dt>
          <dd className="mono small">{job.result_worker_id ?? job.worker_id ?? "—"}</dd>
          <dt>Depth</dt>
          <dd>
            {job.depth} of {job.max_depth}
            {job.parent_job_id && <> · discovered on <Link to={`/jobs/${job.parent_job_id}`}>#{job.parent_job_id}</Link></>}
          </dd>
          <dt>Timeline</dt>
          <dd className="small">
            created {formatTime(job.created_at)} · started {formatTime(job.started_at)} · finished {formatTime(job.finished_at)}
            {" "}(fetch {job.fetch_ms != null ? `${job.fetch_ms} ms` : "—"}, total {durationMs(job.started_at, job.finished_at)})
          </dd>
        </dl>
      </Panel>
      {job.meta && Object.keys(job.meta).length > 0 && (
        <Panel title="Metadata">
          <dl className="kv">
            {Object.entries(job.meta).map(([k, v]) => (
              <div key={k} className="kv-pair">
                <dt className="mono small">{k}</dt>
                <dd>{v}</dd>
              </div>
            ))}
          </dl>
        </Panel>
      )}
      <Panel title={`Outgoing links (${formatNumber(job.links_count ?? 0)})`}>
        {job.links && job.links.length > 0 ? (
          <ul className="links mono small">
            {job.links.map((l) => (
              <li key={l}>{l}</li>
            ))}
          </ul>
        ) : (
          <p className="muted">No links extracted.</p>
        )}
      </Panel>
    </div>
  );
}
