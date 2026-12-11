from crawler_common.config import CommonSettings


class SchedulerSettings(CommonSettings):
    service_name: str = "scheduler"
    health_port: int = 8081

    max_attempts: int = 3
    relay_interval_s: float = 1.0
    relay_batch: int = 500
    max_in_flight: int = 5000          # backpressure: published-but-unclaimed cap
    stuck_after_s: int = 900           # republish jobs published this long ago but never claimed
    reaper_interval_s: float = 2.0
    reaper_batch: int = 500
    link_relay_interval_s: float = 5.0
    link_relay_after_s: int = 30
    follow_external_links: bool = False
    max_links_per_page: int = 50
