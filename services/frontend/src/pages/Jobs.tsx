import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useSearchParams } from "react-router-dom";

import { api } from "../api";
import { ErrorNote, JobsTable, Panel } from "../components";
import { formatNumber } from "../format";
import { JOB_STATUSES, type JobStatus } from "../types";

const PAGE_SIZE = 50;

export default function Jobs() {
  const [params, setParams] = useSearchParams();
  const status = (params.get("status") ?? "") as JobStatus | "";
  const q = params.get("q") ?? "";
  const page = Number(params.get("page") ?? "1");
  const submissionId = params.get("submission_id") ?? undefined;

  const update = (changes: Record<string, string>) => {
    const next = new URLSearchParams(params);
    Object.entries(changes).forEach(([k, v]) => (v ? next.set(k, v) : next.delete(k)));
    if (!("page" in changes)) next.delete("page");
    setParams(next, { replace: true });
  };

  const { data, error, isFetching } = useQuery({
    queryKey: ["jobs", status, q, page, submissionId],
    queryFn: () => api.jobs({ status, q, page, size: PAGE_SIZE, submission_id: submissionId }),
    placeholderData: keepPreviousData,
  });
  const pages = data ? Math.max(1, Math.ceil(data.total / PAGE_SIZE)) : 1;

  return (
    <Panel
      title="Crawl jobs"
      actions={<span className="muted small">{data ? `${formatNumber(data.total)} job(s)` : ""}{isFetching ? " · refreshing" : ""}</span>}
    >
      <div className="filters">
        <select aria-label="Status" value={status} onChange={(e) => update({ status: e.target.value })}>
          <option value="">All statuses</option>
          {JOB_STATUSES.map((s) => (
            <option key={s} value={s}>{s}</option>
          ))}
        </select>
        <input type="search" aria-label="Search" placeholder="Search URL or title" defaultValue={q}
          onKeyDown={(e) => e.key === "Enter" && update({ q: (e.target as HTMLInputElement).value })} />
        {submissionId && (
          <button className="secondary" onClick={() => update({ submission_id: "" })}>
            Clear submission filter
          </button>
        )}
      </div>
      <ErrorNote error={error} />
      {data && <JobsTable items={data.items} />}
      <div className="pager">
        <button className="secondary" disabled={page <= 1} onClick={() => update({ page: String(page - 1) })}>
          Previous
        </button>
        <span className="muted small">
          Page {page} of {pages}
        </span>
        <button className="secondary" disabled={page >= pages} onClick={() => update({ page: String(page + 1) })}>
          Next
        </button>
      </div>
    </Panel>
  );
}
