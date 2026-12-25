"""Kafka topic, header and payload contracts."""

from xunzhou.contracts.events.models import (
    CanalFlatMessage,
    FriendRequestCreated,
    FriendRequestExpired,
    KafkaEventHeaders,
    RedPacketCompleted,
    RedPacketCreated,
    RedPacketReceived,
    parse_red_packet_expiration,
    serialize_red_packet_expiration,
)

from xunzhou.contracts.events.topics import ConsumerGroup, KafkaTopic

__all__ = (
    "CanalFlatMessage",
    "ConsumerGroup",
    "FriendRequestCreated",
    "FriendRequestExpired",
    "KafkaEventHeaders",
    "KafkaTopic",
    "RedPacketCompleted",
    "RedPacketCreated",
    "RedPacketReceived",
    "parse_red_packet_expiration",
    "serialize_red_packet_expiration",
)