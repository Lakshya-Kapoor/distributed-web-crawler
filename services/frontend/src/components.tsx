import type { ReactNode } from "react";
import { Link } from "react-router-dom";

import { formatNumber, formatTime } from "./format";
import type { JobRow, JobStatus } from "./types";

export function StatusBadge({ status }: { status: JobStatus | string }) {
  return <span className={`badge badge-${status.toLowerCase()}`}>{status}</span>;
}

export function StatCard({ label, value, hint, tone }: { label: string; value: number | string | null | undefined; hint?: string; tone?: string }) {
  return (
    <div className={`card stat ${tone ? `stat-${tone}` : ""}`}>
      <div className="stat-label">{label}</div>
      <div className="stat-value">{typeof value === "number" ? formatNumber(value) : (value ?? "—")}</div>
      {hint && <div className="stat-hint">{hint}</div>}
    </div>
  );
}

export function Panel({ title, actions, children }: { title: string; actions?: ReactNode; children: ReactNode }) {
  return (
    <section className="card panel">
      <div className="panel-head">
        <h2>{title}</h2>
        {actions}
      </div>
      {children}
    </section>
  );
}

export function ErrorNote({ error }: { error: unknown }) {
  if (!error) return null;
  return <p className="error">{error instanceof Error ? error.message : String(error)}</p>;
}

export function JobsTable({ items, actions }: { items: JobRow[]; actions?: (job: JobRow) => ReactNode }) {
  if (items.length === 0) return <p className="muted">No jobs match.</p>;
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            <th>ID</th>
            <th>URL</th>
            <th>Title</th>
            <th>HTTP</th>
            <th>Status</th>
            <th>Tries</th>
            <th>Worker</th>
            <th>Created</th>
            <th>Finished</th>
            {actions && <th />}
          </tr>
        </thead>
        <tbody>
          {items.map((j) => (
            <tr key={j.id}>
              <td>
                <Link to={`/jobs/${j.id}`}>{j.id}</Link>
              </td>
              <td className="url" title={j.normalized_url}>
                {j.normalized_url}
              </td>
              <td className="title-cell" title={j.title ?? ""}>
                {j.title ?? <span className="muted">—</span>}
              </td>
              <td>{j.http_status ?? "—"}</td>
              <td>
                <StatusBadge status={j.status} />
              </td>
              <td>
                {j.attempts}/{j.max_attempts}
              </td>
              <td className="mono small">{j.worker_id ?? "—"}</td>
              <td className="small">{formatTime(j.created_at)}</td>
              <td className="small">{formatTime(j.finished_at)}</td>
              {actions && <td>{actions(j)}</td>}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
