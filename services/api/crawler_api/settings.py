from crawler_common.config import CommonSettings


class ApiSettings(CommonSettings):
    service_name: str = "api"
    port: int = 8000
    max_urls_per_request: int = 10000
    chunk_size: int = 500
    max_depth_limit: int = 3
    cors_origins: str = ""
    enable_loadgen: bool = False
    testsite_base_url: str = "http://testsite:8000"
    worker_stale_after_s: int = 30
