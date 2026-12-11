export type JobStatus = "QUEUED" | "PROCESSING" | "COMPLETED" | "FAILED" | "SKIPPED";

export const JOB_STATUSES: JobStatus[] = ["QUEUED", "PROCESSING", "COMPLETED", "FAILED", "SKIPPED"];

export interface Stats {
  total_jobs: number;
  by_status: Record<JobStatus, number>;
  pending: number;
  submissions: number;
  throughput_per_min: { "1m": number; "5m": number; "15m": number };
  failed_15m: number;
  avg_fetch_ms_5m: number | null;
  active_workers: number;
}

export interface TimeseriesPoint {
  t: string;
  completed: number;
  failed: number;
}

export interface Worker {
  worker_id: string;
  pod_name: string;
  version: string | null;
  started_at: string;
  last_seen: string;
  jobs_completed: number;
  jobs_failed: number;
  in_flight: number;
  status: "RUNNING" | "DRAINING" | "STOPPED" | "LOST";
}

export interface QueueSnapshot {
  topic: string;
  group: string;
  partitions: { partition: number; end_offset: number; committed: number; lag: number }[];
  total_lag: number | null;
  error: string | null;
}

export interface JobRow {
  id: number;
  url: string;
  normalized_url: string;
  domain: string;
  status: JobStatus;
  attempts: number;
  max_attempts: number;
  depth: number;
  max_depth: number;
  submission_id: string | null;
  parent_job_id: number | null;
  worker_id: string | null;
  last_error: string | null;
  created_at: string;
  updated_at: string;
  started_at: string | null;
  finished_at: string | null;
  title: string | null;
  http_status: number | null;
  fetch_ms: number | null;
}

export interface JobDetail extends JobRow {
  final_url: string | null;
  content_type: string | null;
  content_length: number | null;
  meta_description: string | null;
  canonical_url: string | null;
  language: string | null;
  meta: Record<string, string> | null;
  links: string[] | null;
  links_count: number | null;
  fetched_at: string | null;
  result_worker_id: string | null;
}

export interface JobPage {
  total: number;
  page: number;
  size: number;
  items: JobRow[];
}

export interface Submission {
  id: string;
  created_at: string;
  total_urls: number;
  invalid_urls: number;
  accepted: number;
  duplicates: number;
  max_depth: number;
  status: "RECEIVED" | "REGISTERED";
  chunks_total: number;
  chunks_done: number;
  jobs_by_status?: Partial<Record<JobStatus, number>>;
}

export interface SubmitResponse {
  submission_id: string;
  total: number;
  invalid: number;
  invalid_urls: string[];
  chunks: number;
  run?: string;
}
