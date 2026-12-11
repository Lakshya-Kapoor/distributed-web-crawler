import { useQuery } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { Area, AreaChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

import { api } from "../api";
import { ErrorNote, Panel, StatCard, StatusBadge } from "../components";
import { formatNumber, formatTime, timeAgo } from "../format";

function hhmmss(iso: string) {
  return new Date(iso).toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function ThroughputChart() {
  const { data, error } = useQuery({ queryKey: ["timeseries"], queryFn: () => api.timeseries(30), refetchInterval: 5000 });
  if (error) return <ErrorNote error={error} />;
  const points = data?.points ?? [];
  return (
    <div className="chart" role="img" aria-label="Jobs completed and failed per 10 second bucket, last 30 minutes">
      <ResponsiveContainer width="100%" height={240}>
        <AreaChart data={points} margin={{ top: 8, right: 12, left: 0, bottom: 0 }}>
          <CartesianGrid stroke="var(--grid)" vertical={false} />
          <XAxis dataKey="t" tickFormatter={hhmmss} minTickGap={48} stroke="var(--text-muted)" fontSize={12} tickLine={false} />
          <YAxis allowDecimals={false} stroke="var(--text-muted)" fontSize={12} tickLine={false} axisLine={false} width={40} />
          <Tooltip
            labelFormatter={(l) => hhmmss(String(l))}
            contentStyle={{ background: "var(--surface-2)", border: "1px solid var(--border)", borderRadius: 8, color: "var(--text)" }}
          />
          <Legend iconType="plainline" wrapperStyle={{ fontSize: 12, color: "var(--text-secondary)" }} />
          <Area type="monotone" dataKey="completed" name="Completed / 10 s" stroke="var(--series-1)" fill="var(--series-1)"
            fillOpacity={0.15} strokeWidth={2} isAnimationActive={false} activeDot={{ r: 4 }} />
          <Area type="monotone" dataKey="failed" name="Failed / 10 s" stroke="var(--series-2)" fill="var(--series-2)"
            fillOpacity={0.15} strokeWidth={2} isAnimationActive={false} activeDot={{ r: 4 }} />
        </AreaChart>
      </ResponsiveContainer>
    </div>
  );
}

function QueuePanel() {
  const { data } = useQuery({ queryKey: ["queue"], queryFn: api.queue });
  const max = Math.max(1, ...(data?.partitions.map((p) => p.lag) ?? [1]));
  return (
    <Panel title="Kafka backlog" actions={<span className="muted small">{data ? `${data.topic} · ${data.group}` : ""}</span>}>
      {data?.error && <p className="error small">Lag unavailable: {data.error}</p>}
      <div className="lag-total">
        <span className="lag-number">{formatNumber(data?.total_lag)}</span>
        <span className="muted"> messages waiting (consumer lag — what KEDA scales on)</span>
      </div>
      <div className="lag-bars">
        {data?.partitions.map((p) => (
          <div key={p.partition} className="lag-row" title={`partition ${p.partition}: end ${p.end_offset}, committed ${p.committed}`}>
            <span className="mono small">p{p.partition}</span>
            <div className="lag-track">
              <div className="lag-fill" style={{ width: `${(p.lag / max) * 100}%` }} />
            </div>
            <span className="mono small lag-value">{formatNumber(p.lag)}</span>
          </div>
        ))}
      </div>
    </Panel>
  );
}

function WorkersPanel() {
  const { data, error } = useQuery({ queryKey: ["workers"], queryFn: api.workers });
  const live = data?.filter((w) => w.status === "RUNNING" || w.status === "DRAINING").length ?? 0;
  return (
    <Panel title="Workers" actions={<span className="muted small">{live} live pod(s)</span>}>
      <ErrorNote error={error} />
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Pod</th>
              <th>Status</th>
              <th>In flight</th>
              <th>Completed</th>
              <th>Failed</th>
              <th>Version</th>
              <th>Started</th>
              <th>Last seen</th>
            </tr>
          </thead>
          <tbody>
            {data?.map((w) => (
              <tr key={w.worker_id}>
                <td className="mono small">{w.pod_name}</td>
                <td>
                  <StatusBadge status={w.status} />
                </td>
                <td>{w.in_flight}</td>
                <td>{formatNumber(w.jobs_completed)}</td>
                <td>{formatNumber(w.jobs_failed)}</td>
                <td className="mono small">{w.version}</td>
                <td className="small">{formatTime(w.started_at)}</td>
                <td className="small">{timeAgo(w.last_seen)}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {data?.length === 0 && <p className="muted">No workers have reported in the last 10 minutes.</p>}
      </div>
    </Panel>
  );
}

function SubmissionsPanel() {
  const { data } = useQuery({ queryKey: ["submissions"], queryFn: api.submissions, refetchInterval: 4000 });
  return (
    <Panel title="Recent submissions">
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Submitted</th>
              <th>URLs</th>
              <th>Accepted</th>
              <th>Duplicates</th>
              <th>Invalid</th>
              <th>Depth</th>
              <th>Status</th>
            </tr>
          </thead>
          <tbody>
            {data?.map((s) => (
              <tr key={s.id}>
                <td className="small">
                  <Link to={`/jobs?submission_id=${s.id}`}>{formatTime(s.created_at)}</Link>
                </td>
                <td>{formatNumber(s.total_urls)}</td>
                <td>{formatNumber(s.accepted)}</td>
                <td>{formatNumber(s.duplicates)}</td>
                <td>{formatNumber(s.invalid_urls)}</td>
                <td>{s.max_depth}</td>
                <td>
                  <StatusBadge status={s.status} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Panel>
  );
}

export default function Overview() {
  const { data: s, error } = useQuery({ queryKey: ["stats"], queryFn: api.stats });
  return (
    <div className="stack">
      <ErrorNote error={error} />
      <div className="stats-grid">
        <StatCard label="Total URLs" value={s?.total_jobs} hint={s ? `${formatNumber(s.submissions)} submissions` : undefined} />
        <StatCard label="Completed" value={s?.by_status.COMPLETED} tone="good" />
        <StatCard label="Pending" value={s?.pending} hint={s ? `${formatNumber(s.by_status.PROCESSING)} processing now` : undefined} />
        <StatCard label="Failed (DLQ)" value={s?.by_status.FAILED} tone="bad" hint={s ? `${formatNumber(s.failed_15m)} in last 15 min` : undefined} />
        <StatCard label="Skipped (robots)" value={s?.by_status.SKIPPED} />
        <StatCard label="Throughput" value={s ? `${formatNumber(s.throughput_per_min["1m"])}/min` : null}
          hint={s ? `5m avg ${s.throughput_per_min["5m"]}/min` : undefined} />
        <StatCard label="Active workers" value={s?.active_workers} />
        <StatCard label="Avg fetch" value={s?.avg_fetch_ms_5m != null ? `${s.avg_fetch_ms_5m} ms` : null} hint="last 5 min" />
      </div>
      <Panel title="Throughput (last 30 minutes)">
        <ThroughputChart />
      </Panel>
      <div className="two-col">
        <QueuePanel />
        <SubmissionsPanel />
      </div>
      <WorkersPanel />
    </div>
  );
}
