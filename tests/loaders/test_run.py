from loaders.run import redact


def test_redact_drops_query_strings():
    message = "HTTPError: 403 for url: https://api.example.gov/data?get=NAME&key=abc123secret"
    assert redact(message) == "HTTPError: 403 for url: https://api.example.gov/data?<query removed>"


def test_redact_blanks_known_secrets(monkeypatch):
    monkeypatch.setenv("EXAMPLE_API_KEY", "s3cret-value-123")
    assert redact("auth failed with s3cret-value-123 in header") == "auth failed with <redacted> in header"


def test_redact_leaves_plain_messages():
    assert redact("ValueError: no rows in https://example.org/file.csv") == (
        "ValueError: no rows in https://example.org/file.csv")
