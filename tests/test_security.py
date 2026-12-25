"""Unit tests for JWT codec and Argon2/legacy-MD5 password management."""

import hashlib
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import SecretStr
from user_service.auth.passwords import PasswordManager
from xunzhou.foundation.security.jwt import (
    JwtCodec,
    TokenExpiredError,
    TokenInvalidError,
    TokenMissingError,
    TokenType,
)

TEST_SECRET = "xunzhou-unit-test-jwt-secret-key-0123456789"


def test_jwt_encode_and_decode_roundtrip() -> None:
    codec = JwtCodec(TEST_SECRET, issuer="xunzhou-im", audience="xunzhou-clients")
    token = codec.encode(
        subject="10001",
        expires_in=timedelta(minutes=15),
        token_type=TokenType.ACCESS,
        additional_claims={"jti": "test-jti-1"},
    )
    claims = codec.decode(token, expected_type=TokenType.ACCESS)
    assert claims.sub == "10001"
    assert claims.token_type is TokenType.ACCESS
    assert getattr(claims, "jti") == "test-jti-1"


def test_jwt_rejects_expired_wrong_type_and_wrong_secret() -> None:
    codec = JwtCodec(TEST_SECRET)
    expired = codec.encode(
        subject="10001",
        expires_in=timedelta(seconds=10),
        token_type=TokenType.ACCESS,
        now=datetime.now(UTC) - timedelta(minutes=5),
    )
    with pytest.raises(TokenExpiredError):
        codec.decode(expired)

    refresh = codec.encode(
        subject="10001",
        expires_in=timedelta(minutes=5),
        token_type=TokenType.REFRESH,
    )
    with pytest.raises(TokenInvalidError):
        codec.decode(refresh, expected_type=TokenType.ACCESS)

    other_codec = JwtCodec("another-secret-key-that-is-at-least-32-chars!!")
    with pytest.raises(TokenInvalidError) as exc_info:
        other_codec.decode(refresh)
    assert TEST_SECRET not in str(exc_info.value)

    with pytest.raises(TokenMissingError):
        codec.decode(None)


def test_jwt_rejects_short_secret() -> None:
    with pytest.raises(ValueError):
        JwtCodec("too-short")


def test_password_manager_argon2_and_legacy_upgrade() -> None:
    legacy_salt = SecretStr("legacy-salt-test")
    manager = PasswordManager(legacy_salt=legacy_salt)

    hashed = manager.hash_password("S3cur3P@ss!")
    assert hashed.startswith("$argon2")
    assert manager.verify(hashed, "S3cur3P@ss!").valid is True
    assert manager.verify(hashed, "wrong-pass").valid is False

    # Legacy MD5 password verifies and produces an upgraded Argon2 hash
    legacy_md5 = hashlib.md5(b"legacy-salt-testOldPass123").hexdigest()
    result = manager.verify(legacy_md5, "OldPass123")
    assert result.valid is True
    assert result.upgraded_hash is not None
    assert result.upgraded_hash.startswith("$argon2")
    assert manager.verify(result.upgraded_hash, "OldPass123").valid is True

    with pytest.raises(ValueError):
        manager.hash_password("")
