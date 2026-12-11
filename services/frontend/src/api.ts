import type {
  JobDetail, JobPage, JobStatus, QueueSnapshot, Stats, Submission, SubmitResponse, TimeseriesPoint, Worker,
} from "./types";

export class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message);
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`/api/v1${path}`, {
    ...init,
    headers: { "Content-Type": "application/json", ...(init?.headers ?? {}) },
  });
  if (!res.ok) {
    let detail = res.statusText;
    try {
      const body = await res.json();
      detail = typeof body.detail === "string" ? body.detail : JSON.stringify(body.detail);
    } catch {
      /* non-JSON error body */
    }
    throw new ApiError(res.status, detail);
  }
  return res.json() as Promise<T>;
}

export interface JobQuery {
  status?: JobStatus | "";
  q?: string;
  page?: number;
  size?: number;
  submission_id?: string;
}

export const api = {
  version: () => request<{ service: string; version: string; pod: string }>("/version"),
  stats: () => request<Stats>("/stats"),
  timeseries: (minutes = 30) => request<{ bucket_s: number; points: TimeseriesPoint[] }>(`/stats/timeseries?minutes=${minutes}`),
  workers: () => request<Worker[]>("/workers"),
  queue: () => request<QueueSnapshot>("/queue"),
  jobs: (query: JobQuery) => {
    const params = new URLSearchParams();
    Object.entries(query).forEach(([k, v]) => {
      if (v !== undefined && v !== "") params.set(k, String(v));
    });
    return request<JobPage>(`/jobs?${params}`);
  },
  job: (id: number) => request<JobDetail>(`/jobs/${id}`),
  retry: (id: number) => request<{ job_id: number }>(`/jobs/${id}/retry`, { method: "POST" }),
  submit: (urls: string[], maxDepth: number) =>
    request<SubmitResponse>("/submissions", { method: "POST", body: JSON.stringify({ urls, max_depth: maxDepth }) }),
  loadgen: (count: number, maxDepth: number, includeFailures: boolean) =>
    request<SubmitResponse>("/loadgen", {
      method: "POST",
      body: JSON.stringify({ count, max_depth: maxDepth, include_failures: includeFailures }),
    }),
  submissions: () => request<Submission[]>("/submissions?limit=10"),
  submission: (id: string) => request<Submission>(`/submissions/${id}`),
};
