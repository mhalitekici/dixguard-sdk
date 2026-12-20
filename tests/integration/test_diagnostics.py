import json

import pytest

from .test_advanced import Backend


@pytest.mark.parametrize("negotiated", [True, False])
def test_failure_fields_are_opt_in_and_original_exception_survives(negotiated: bool) -> None:
    backend = Backend()
    backend.diagnostics = negotiated
    original = TimeoutError("private-prompt")
    with backend.supervisor(None) as sdk:
        with pytest.raises(TimeoutError) as raised, sdk.llm("local", "sample") as span:
            assert not span.set_failure_details(origin="private-key")
            assert not span.set_failure_details(http_status=200)
            assert not span.set_retry_count(33)
            assert span.set_failure_details(http_status=429, origin="provider") == negotiated
            assert span.set_retry_count(2) == negotiated
            raise original
        assert raised.value is original
        with sdk.tool("sample") as span:
            span.set_failure_details(validation_failed=True)
            span.set_retry_count(0)
        assert sdk.flush(3)
    spans = [
        span for path, data in backend.captured if path == "/v2/spans" for span in data["spans"]
    ]
    failed, completed = spans
    assert "failure" not in completed
    if negotiated:
        assert failed["failure"] == {
            "http_status": 429,
            "origin": "provider",
            "retryable": None,
            "validation_failed": False,
        }
        assert failed["retry_count"] == 2 and completed["retry_count"] == 0
    else:
        assert all("failure" not in span and "retry_count" not in span for span in spans)
    assert "private" not in json.dumps(spans)
