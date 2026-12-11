from dataclasses import dataclass

from crawler_common.config import CommonSettings


@dataclass(frozen=True)
class DomainPolicy:
    crawl_delay_ms: int
    concurrency: int  # max in-flight requests per pod
    overridden: bool = False


class WorkerSettings(CommonSettings):
    service_name: str = "crawler-worker"
    health_port: int = 8081

    worker_concurrency: int = 4
    drain_timeout_s: float = 25.0  # must stay below terminationGracePeriodSeconds
    lease_seconds: int = 30
    retry_base_delay_s: float = 5.0
    heartbeat_interval_s: float = 5.0

    fetch_timeout_s: float = 15.0
    max_body_bytes: int = 2 * 1024 * 1024
    max_redirects: int = 5
    max_links: int = 500
    user_agent: str = "SPE-Crawler/1.0 (+https://github.com/Lakshya-Kapoor/distributed-web-crawler)"

    default_crawl_delay_ms: int = 1000
    per_domain_concurrency: int = 2
    max_throttle_wait_s: float = 10.0
    robots_ttl_s: int = 3600
    # "host:delay_ms:concurrency,..." e.g. "testsite:0:4" (overrides robots Crawl-delay too)
    domain_overrides: str = ""
    # Hosts allowed to resolve to private/cluster addresses (SSRF guard exemption).
    crawl_allowlist: str = ""

    def overrides(self) -> dict[str, DomainPolicy]:
        result = {}
        for item in filter(None, (s.strip() for s in self.domain_overrides.split(","))):
            host, delay, conc = item.split(":")
            result[host.lower()] = DomainPolicy(int(delay), int(conc), overridden=True)
        return result

    def allowlist(self) -> set[str]:
        return {h.strip().lower() for h in self.crawl_allowlist.split(",") if h.strip()}

    def policy_for(self, domain: str) -> DomainPolicy:
        return self.overrides().get(domain, DomainPolicy(self.default_crawl_delay_ms, self.per_domain_concurrency))
