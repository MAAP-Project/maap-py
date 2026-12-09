"""Unit tests for the output_bucket/output_prefix arguments of submit_job."""

from unittest.mock import MagicMock, patch

import pytest

from maap.maap import MAAP


@pytest.fixture
def maap():
    client = MAAP.__new__(MAAP)
    client.config = MagicMock(processes_ogc="https://api.example.test/ogc/processes")
    client._get_api_header = lambda content_type=None: {}
    return client


def _submit(maap, status_code=200, body=None, **kwargs):
    response = MagicMock(status_code=status_code, text="raw error")
    response.json.return_value = body if body is not None else {}
    with patch("maap.maap.requests.post", return_value=response) as post:
        result = maap.submit_job(7, {"a": 1}, "queue", **kwargs)
    return result, response, post


def test_omitted_leaves_request_body_unchanged(maap):
    _, _, post = _submit(maap)
    assert post.call_args.kwargs["json"] == {"inputs": {"a": 1}, "queue": "queue"}


def test_bucket_and_prefix_are_sent(maap):
    _, _, post = _submit(maap, output_bucket="org-bucket", output_prefix="team/x")
    body = post.call_args.kwargs["json"]
    assert body["output_bucket"] == "org-bucket"
    assert body["output_prefix"] == "team/x"


def test_bucket_without_prefix(maap):
    _, _, post = _submit(maap, output_bucket="org-bucket")
    body = post.call_args.kwargs["json"]
    assert body["output_bucket"] == "org-bucket"
    assert "output_prefix" not in body


def test_dedup_and_tag_are_sent_alongside_the_output_target(maap):
    _, _, post = _submit(maap, dedup="true", tag="my-run", output_bucket="org-bucket")
    assert post.call_args.kwargs["json"] == {
        "inputs": {"a": 1}, "queue": "queue", "dedup": "true", "tag": "my-run",
        "output_bucket": "org-bucket"}


def test_prefix_without_bucket_is_rejected_before_any_request(maap):
    with patch("maap.maap.requests.post") as post:
        with pytest.raises(ValueError, match="requires output_bucket"):
            maap.submit_job(7, {}, "queue", output_prefix="team")
    post.assert_not_called()


def test_forbidden_bucket_raises_readable_error(maap):
    with pytest.raises(PermissionError, match="org-bucket.*read-only"):
        _submit(maap, 403, {"detail": "read-only grant"}, output_bucket="org-bucket")


def test_forbidden_without_bucket_still_returns_response(maap):
    result, response, _ = _submit(maap, 403)
    assert result is response


@pytest.mark.parametrize("body", [ValueError("not json"), ["unexpected"], {}])
def test_error_detail_falls_back_to_response_text(body):
    response = MagicMock(text="raw error")
    if isinstance(body, ValueError):
        response.json.side_effect = body
    else:
        response.json.return_value = body
    assert MAAP._error_detail(response) == "raw error"
