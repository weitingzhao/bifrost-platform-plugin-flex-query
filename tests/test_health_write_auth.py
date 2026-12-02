"""2026-12-02, sweep 6: write routes let any caller through when
FLEX_QUERY_WRITE_TOKEN is empty, and whether PROD's is empty could not be
seen without reading the Secret. /health now says armed or open, never the
token; the empty case is the control."""

from bifrost_flex_query.api.health import health


def test_health_says_whether_writes_check_a_token(monkeypatch):
    monkeypatch.setenv("FLEX_QUERY_WRITE_TOKEN", "s3cret-value")
    body = health()
    assert body["write_auth"] == "armed"
    assert "s3cret-value" not in str(body)
    monkeypatch.setenv("FLEX_QUERY_WRITE_TOKEN", "")
    assert health()["write_auth"] == "open"
