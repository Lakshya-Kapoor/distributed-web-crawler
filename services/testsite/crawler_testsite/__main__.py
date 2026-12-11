import os

import uvicorn

if __name__ == "__main__":
    uvicorn.run("crawler_testsite.main:app", host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
                log_config=None, access_log=False, workers=int(os.environ.get("WEB_CONCURRENCY", "1")))
