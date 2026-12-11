import json
import logging
from datetime import UTC, datetime
from uuid import uuid4

from crawler_common.logs import JsonFormatter, setup_logging
from crawler_common.messages import JobMessage, SubmissionChunk, encode


def test_json_log_line_has_context_and_extras():
    setup_logging("unit", "1.2.3", "pod-a")
    record = logging.makeLogRecord({"msg": "job_completed", "levelname": "INFO", "name": "t"})
    record.job_id = 42
    doc = json.loads(JsonFormatter().format(record))
    assert doc["event"] == "job_completed"
    assert doc["service"] == "unit" and doc["version"] == "1.2.3" and doc["pod"] == "pod-a"
    assert doc["job_id"] == 42


def test_message_roundtrip():
    msg = JobMessage(job_id=1, url="http://a/", depth=0, enqueued_at=datetime.now(UTC))
    assert JobMessage.model_validate_json(encode(msg)) == msg
    chunk = SubmissionChunk(submission_id=uuid4(), chunk_no=0, urls=["http://a/"], max_depth=1)
    assert SubmissionChunk.model_validate_json(encode(chunk)).urls == ["http://a/"]
