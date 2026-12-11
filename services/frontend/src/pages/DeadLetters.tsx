import { keepPreviousData, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";

import { api } from "../api";
import { ErrorNote, JobsTable, Panel } from "../components";
import { formatNumber } from "../format";

export default function DeadLetters() {
  const qc = useQueryClient();
  const [page, setPage] = useState(1);
  const { data, error } = useQuery({
    queryKey: ["jobs", "FAILED", page],
    queryFn: () => api.jobs({ status: "FAILED", page, size: 50 }),
    placeholderData: keepPreviousData,
  });
  const retry = useMutation({
    mutationFn: (id: number) => api.retry(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["jobs"] }),
  });
  const pages = data ? Math.max(1, Math.ceil(data.total / 50)) : 1;

  return (
    <Panel title="Dead letters" actions={<span className="muted small">{formatNumber(data?.total)} failed job(s)</span>}>
      <p className="muted small">
        Jobs that exhausted their retry budget. Each one was also published to the <code>crawl.dlq</code> Kafka topic.
      </p>
      <ErrorNote error={error ?? retry.error} />
      {data && (
        <JobsTable
          items={data.items}
          actions={(j) => (
            <button className="secondary small-btn" disabled={retry.isPending} onClick={() => retry.mutate(j.id)}>
              Retry
            </button>
          )}
        />
      )}
      {data && data.items.some((j) => j.last_error) && (
        <details>
          <summary>Errors on this page</summary>
          <ul className="small mono">
            {data.items.map((j) => (
              <li key={j.id}>#{j.id}: {j.last_error}</li>
            ))}
          </ul>
        </details>
      )}
      <div className="pager">
        <button className="secondary" disabled={page <= 1} onClick={() => setPage(page - 1)}>Previous</button>
        <span className="muted small">Page {page} of {pages}</span>
        <button className="secondary" disabled={page >= pages} onClick={() => setPage(page + 1)}>Next</button>
      </div>
    </Panel>
  );
}
