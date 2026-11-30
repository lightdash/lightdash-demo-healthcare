import pytest

from loaders.sources import http


class _Raw:
    def __init__(self, received):
        self._received = received

    def tell(self):
        return self._received


class _Response:
    """`received` is the bytes that came over the wire; it differs from the body when the response is compressed."""

    def __init__(self, body, headers, received=None):
        self._body, self.headers = body, headers
        self.raw = _Raw(len(body) if received is None else received)

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size):
        yield self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def test_download_writes_the_whole_body(monkeypatch, tmp_path):
    monkeypatch.setattr(http.requests, "get", lambda url, **kw: _Response(b"abcdef", {"Content-Length": "6"}))
    assert http.download("u", tmp_path / "f").read_bytes() == b"abcdef"


def test_download_shorter_than_content_length_raises(monkeypatch, tmp_path):
    monkeypatch.setattr(http.requests, "get", lambda url, **kw: _Response(b"abc", {"Content-Length": "6"}))
    with pytest.raises(IOError, match="got 3 of 6 bytes"):
        http.download("u", tmp_path / "f")


def test_download_of_a_compressed_response_is_checked_against_the_bytes_received(monkeypatch, tmp_path):
    response = _Response(b"abcdefghij", {"Content-Length": "4", "Content-Encoding": "gzip"}, received=4)
    monkeypatch.setattr(http.requests, "get", lambda url, **kw: response)
    assert http.download("u", tmp_path / "f").read_bytes() == b"abcdefghij"


def test_download_without_a_content_length_is_accepted(monkeypatch, tmp_path):
    monkeypatch.setattr(http.requests, "get", lambda url, **kw: _Response(b"abc", {}))
    assert http.download("u", tmp_path / "f").read_bytes() == b"abc"
