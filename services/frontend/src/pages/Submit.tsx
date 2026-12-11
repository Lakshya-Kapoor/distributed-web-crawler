import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { Link } from "react-router-dom";

import { api, ApiError } from "../api";
import { ErrorNote, Panel, StatusBadge } from "../components";
import { formatNumber, parseUrlList } from "../format";
import type { SubmitResponse } from "../types";

function SubmissionResult({ result }: { result: SubmitResponse }) {
  const { data } = useQuery({
    queryKey: ["submission", result.submission_id],
    queryFn: () => api.submission(result.submission_id),
    refetchInterval: 1500,
  });
  return (
    <Panel title="Submission status" actions={data && <StatusBadge status={data.status} />}>
      <dl className="kv">
        <dt>Submission</dt>
        <dd className="mono small">
          <Link to={`/jobs?submission_id=${result.submission_id}`}>{result.submission_id}</Link>
        </dd>
        <dt>URLs received</dt>
        <dd>{formatNumber(result.total)}</dd>
        <dt>Rejected as invalid</dt>
        <dd>{formatNumber(data?.invalid_urls ?? result.invalid)}</dd>
        <dt>Registered as new jobs</dt>
        <dd>{formatNumber(data?.accepted)}</dd>
        <dt>Duplicates skipped</dt>
        <dd>{formatNumber(data?.duplicates)}</dd>
        <dt>Chunks registered</dt>
        <dd>
          {data?.chunks_done ?? 0} / {data?.chunks_total ?? result.chunks}
        </dd>
        {data?.jobs_by_status && (
          <>
            <dt>Jobs by status</dt>
            <dd>
              {Object.entries(data.jobs_by_status).map(([k, v]) => (
                <span key={k} className="inline-stat">
                  <StatusBadge status={k} /> {formatNumber(v)}
                </span>
              ))}
            </dd>
          </>
        )}
      </dl>
      {result.invalid_urls.length > 0 && (
        <details>
          <summary>Invalid URLs ({result.invalid_urls.length})</summary>
          <ul className="small mono">
            {result.invalid_urls.map((u, i) => (
              <li key={i}>{u || "(empty)"}</li>
            ))}
          </ul>
        </details>
      )}
    </Panel>
  );
}

export default function Submit() {
  const qc = useQueryClient();
  const [text, setText] = useState("");
  const [depth, setDepth] = useState(0);
  const [count, setCount] = useState(2000);
  const [genDepth, setGenDepth] = useState(0);
  const [failures, setFailures] = useState(false);
  const [result, setResult] = useState<SubmitResponse | null>(null);

  const onDone = (r: SubmitResponse) => {
    setResult(r);
    qc.invalidateQueries({ queryKey: ["submissions"] });
  };
  const submit = useMutation({ mutationFn: () => api.submit(parseUrlList(text), depth), onSuccess: onDone });
  const loadgen = useMutation({ mutationFn: () => api.loadgen(count, genDepth, failures), onSuccess: onDone });
  const urls = parseUrlList(text);

  return (
    <div className="stack">
      <div className="two-col">
        <Panel title="Submit URLs">
          <form
            onSubmit={(e) => {
              e.preventDefault();
              submit.mutate();
            }}
          >
            <label className="field">
              <span>One URL per line (or separated by spaces/commas)</span>
              <textarea rows={10} value={text} onChange={(e) => setText(e.target.value)}
                placeholder={"https://books.toscrape.com/\nhttps://quotes.toscrape.com/"} />
            </label>
            <div className="row">
              <label className="field inline">
                <span>Follow links to depth</span>
                <select value={depth} onChange={(e) => setDepth(Number(e.target.value))}>
                  {[0, 1, 2, 3].map((d) => (
                    <option key={d} value={d}>{d}</option>
                  ))}
                </select>
              </label>
              <button type="submit" disabled={urls.length === 0 || submit.isPending}>
                {submit.isPending ? "Submitting…" : `Submit ${formatNumber(urls.length)} URL(s)`}
              </button>
            </div>
            <ErrorNote error={submit.error} />
          </form>
        </Panel>
        <Panel title="Load generator (in-cluster test site)">
          <form
            onSubmit={(e) => {
              e.preventDefault();
              loadgen.mutate();
            }}
          >
            <p className="muted small">
              Generates unique URLs on the synthetic test site (300–800 ms per page) to demonstrate distribution
              across workers and KEDA autoscaling.
            </p>
            <label className="field inline">
              <span>Number of URLs</span>
              <input type="number" min={1} max={10000} value={count} onChange={(e) => setCount(Number(e.target.value))} />
            </label>
            <label className="field inline">
              <span>Follow links to depth</span>
              <select value={genDepth} onChange={(e) => setGenDepth(Number(e.target.value))}>
                {[0, 1, 2].map((d) => (
                  <option key={d} value={d}>{d}</option>
                ))}
              </select>
            </label>
            <label className="check">
              <input type="checkbox" checked={failures} onChange={(e) => setFailures(e.target.checked)} />
              Include flaky, broken, slow and robots-blocked pages
            </label>
            <div className="row">
              <button type="submit" disabled={loadgen.isPending || count < 1 || count > 10000}>
                {loadgen.isPending ? "Generating…" : `Generate ${formatNumber(count)} URLs`}
              </button>
            </div>
            {loadgen.error instanceof ApiError && loadgen.error.status === 404 ? (
              <p className="error">The load generator is disabled on this deployment.</p>
            ) : (
              <ErrorNote error={loadgen.error} />
            )}
          </form>
        </Panel>
      </div>
      {result && <SubmissionResult key={result.submission_id} result={result} />}
    </div>
  );
}
