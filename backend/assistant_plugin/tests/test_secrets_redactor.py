import pytest
from assistant_plugin.security.secrets_redactor import SecretsRedactor


@pytest.fixture
def redactor():
    return SecretsRedactor()


def test_redacts_aws_access_key(redactor):
    text = "Using key AKIAIOSFODNN7EXAMPLE for S3 access"
    result = redactor.redact(text)
    assert "AKIAIOSFODNN7EXAMPLE" not in result
    assert "[REDACTED]" in result


def test_redacts_bearer_token(redactor):
    text = "Authorization: Bearer eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ1c2VyIn0.sig"
    result = redactor.redact(text)
    assert "eyJhbGciOiJSUzI1NiJ9" not in result


def test_redacts_password_in_log(redactor):
    text = "Connecting with password=super_secret_password123 to database"
    result = redactor.redact(text)
    assert "super_secret_password123" not in result


def test_redacts_connection_string(redactor):
    text = "Using postgresql://user:my_password@host:5432/db for connection"
    result = redactor.redact(text)
    assert "my_password" not in result


def test_clean_log_unchanged(redactor):
    text = "INFO - Task started successfully. Processing 100 records."
    result = redactor.redact(text)
    assert result == text


def test_count_redactions(redactor):
    text = "password=abc123\nAKIAIOSFODNN7EXAMPLE"
    _, count = redactor.redact_with_count(text)
    assert count >= 2
