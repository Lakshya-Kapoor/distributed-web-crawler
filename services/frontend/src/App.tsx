import { useQuery } from "@tanstack/react-query";
import { NavLink, Route, Routes } from "react-router-dom";

import { api } from "./api";
import DeadLetters from "./pages/DeadLetters";
import JobDetail from "./pages/JobDetail";
import Jobs from "./pages/Jobs";
import Overview from "./pages/Overview";
import Submit from "./pages/Submit";

export const FRONTEND_VERSION: string = import.meta.env.VITE_APP_VERSION ?? "dev";
// Shown in the header; changing it is the "seamless update" demo (push -> Jenkins -> refresh).
export const TAGLINE = "Distributed, auto-scaling web crawler";

const NAV = [
  { to: "/", label: "Overview", end: true },
  { to: "/submit", label: "Submit" },
  { to: "/jobs", label: "Jobs" },
  { to: "/dead-letters", label: "Dead letters" },
];

export function VersionFooter() {
  const { data, isError } = useQuery({ queryKey: ["version"], queryFn: api.version, refetchInterval: 10000 });
  return (
    <footer className="footer">
      <span>
        frontend <code>{FRONTEND_VERSION}</code>
      </span>
      <span>
        api <code>{isError ? "unreachable" : (data?.version ?? "…")}</code>
      </span>
    </footer>
  );
}

export default function App() {
  return (
    <div className="shell">
      <header className="header">
        <div className="brand">
          <span className="logo" aria-hidden>
            ◎
          </span>
          <div>
            <div className="brand-name">Crawler Control</div>
            <div className="brand-tagline">{TAGLINE}</div>
          </div>
        </div>
        <nav className="nav">
          {NAV.map((n) => (
            <NavLink key={n.to} to={n.to} end={n.end} className={({ isActive }) => (isActive ? "active" : "")}>
              {n.label}
            </NavLink>
          ))}
        </nav>
      </header>
      <main className="main">
        <Routes>
          <Route path="/" element={<Overview />} />
          <Route path="/submit" element={<Submit />} />
          <Route path="/jobs" element={<Jobs />} />
          <Route path="/jobs/:id" element={<JobDetail />} />
          <Route path="/dead-letters" element={<DeadLetters />} />
          <Route path="*" element={<p className="muted">Page not found.</p>} />
        </Routes>
      </main>
      <VersionFooter />
    </div>
  );
}
