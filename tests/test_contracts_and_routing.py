"""Unit tests for wire contracts and Nacos consistent-hash instance selection."""

import pytest
from pydantic import ValidationError
from xunzhou.contracts.http.auth import LoginSessionResponse
from xunzhou.contracts.websocket import WEBSOCKET_PATH
from xunzhou.foundation.discovery.models import ServiceInstance
from xunzhou.foundation.discovery.nacos import NacosRegistry


def test_login_session_wire_serialization_uses_ws_uri() -> None:
    assert WEBSOCKET_PATH == "/ws/im"
    session = LoginSessionResponse(
        user_id=1001,
        email="user@example.com",
        nickname="XunZhou",
        access_token="access-tok",
        refresh_token="refresh-tok",
        ws_uri="127.0.0.1:9101/ws/im",
        offline_time=1_735_000_000_000,
    )
    wire = session.to_wire()
    assert wire["userId"] == 1001
    assert wire["wsUri"] == "127.0.0.1:9101/ws/im"
    assert wire["accessToken"] == "access-tok"
    assert wire["refreshToken"] == "refresh-tok"


def test_contract_model_forbids_unknown_fields() -> None:
    with pytest.raises(ValidationError):
        LoginSessionResponse(
            user_id=1,
            email="a@example.com",
            access_token="a",
            refresh_token="r",
            unexpected_field="boom",  # type: ignore[call-arg]
        )


def test_nacos_choose_instance_consistent_and_health_filtered() -> None:
    instances = [
        ServiceInstance(service_name="RealTimeService", ip="10.0.0.1", port=9101),
        ServiceInstance(service_name="RealTimeService", ip="10.0.0.2", port=9101),
        ServiceInstance(service_name="RealTimeService", ip="10.0.0.3", port=9101, healthy=False),
    ]
    chosen_a = NacosRegistry.choose_instance(instances, routing_key="user-42")
    chosen_b = NacosRegistry.choose_instance(instances, routing_key="user-42")
    assert chosen_a == chosen_b
    assert chosen_a.ip in {"10.0.0.1", "10.0.0.2"}

    with pytest.raises(LookupError):
        NacosRegistry.choose_instance(
            [ServiceInstance(service_name="RealTimeService", ip="10.0.0.3", port=9101, healthy=False)],
            routing_key="user-42",
        )
