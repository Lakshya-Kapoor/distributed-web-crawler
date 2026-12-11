import uvicorn

from crawler_api.main import settings

if __name__ == "__main__":
    # log_config=None keeps our JSON logging; access logs come from our own middleware.
    uvicorn.run("crawler_api.main:app", host="0.0.0.0", port=settings.port, log_config=None,
                access_log=False, proxy_headers=True, forwarded_allow_ips="*")
