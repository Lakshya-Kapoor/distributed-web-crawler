import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import { VersionFooter } from "../App";
import { JobsTable, StatCard, StatusBadge } from "../components";
import { formatNumber, parseUrlList, timeAgo } from "../format";
import type { JobRow } from "../types";

function withProviders(ui: React.ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <MemoryRouter>{ui}</MemoryRouter>
    </QueryClientProvider>,
  );
}

afterEach(() => vi.restoreAllMocks());

describe("format helpers", () => {
  it("parses URL lists split by newlines, spaces and commas", () => {
    expect(parseUrlList("http://a.com\nhttp://b.com, http://c.com  \n\n")).toEqual([
      "http://a.com", "http://b.com", "http://c.com",
    ]);
  });
  it("formats numbers and relative times", () => {
    expect(formatNumber(12345)).toBe("12,345");
    expect(formatNumber(null)).toBe("—");
    const now = new Date("2026-01-01T00:10:00Z");
    expect(timeAgo("2026-01-01T00:09:30Z", now)).toBe("30s ago");
    expect(timeAgo("2026-01-01T00:00:00Z", now)).toBe("10m ago");
  });
});

describe("components", () => {
  it("renders a stat card and status badge", () => {
    render(<StatCard label="Completed" value={1500} hint="all good" />);
    expect(screen.getByText("1,500")).toBeInTheDocument();
    render(<StatusBadge status="FAILED" />);
    expect(screen.getByText("FAILED")).toHaveClass("badge-failed");
  });

  it("renders job rows with links to detail pages", () => {
    const job: JobRow = {
      id: 7, url: "http://a.com", normalized_url: "http://a.com/", domain: "a.com", status: "COMPLETED",
      attempts: 1, max_attempts: 3, depth: 0, max_depth: 0, submission_id: null, parent_job_id: null,
      worker_id: "crawler-worker-abc", last_error: null, created_at: "2026-01-01T00:00:00Z",
      updated_at: "2026-01-01T00:00:01Z", started_at: null, finished_at: null, title: "Example", http_status: 200,
      fetch_ms: 120,
    };
    withProviders(<JobsTable items={[job]} />);
    expect(screen.getByRole("link", { name: "7" })).toHaveAttribute("href", "/jobs/7");
    expect(screen.getByText("Example")).toBeInTheDocument();
  });

  it("shows the API version in the footer", async () => {
    vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({ service: "api", version: "42-abc1234", pod: "api-1" }), { status: 200 }),
    );
    withProviders(<VersionFooter />);
    expect(await screen.findByText("42-abc1234")).toBeInTheDocument();
  });
});
