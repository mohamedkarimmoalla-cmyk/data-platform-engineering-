from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from config.settings import KafkaSettings, LakehouseSettings, StreamingSettings, parse_duration


@pytest.mark.parametrize(
    ("text", "seconds"),
    [
        ("10 seconds", 10),
        ("1 minute", 60),
        ("5 minutes", 300),
        ("2 hours", 7200),
        (" 1 second ", 1),
    ],
)
def test_parse_duration(text: str, seconds: int) -> None:
    assert parse_duration(text) == seconds


@pytest.mark.parametrize("text", ["", "10", "ten seconds", "0 seconds", "5 days", "-1 minute"])
def test_parse_duration_rejects_invalid(text: str) -> None:
    with pytest.raises(ValueError):
        parse_duration(text)


def test_kafka_topics_follow_prefix() -> None:
    settings = KafkaSettings(topic_prefix="ev")
    assert settings.topics == ["ev.iot", "ev.app", "ev.finance", "ev.infra"]
    with pytest.raises(ValueError):
        settings.topic_for("unknown")


def test_kafka_settings_validation() -> None:
    with pytest.raises(ValidationError):
        KafkaSettings(acks="2")
    with pytest.raises(ValidationError):
        KafkaSettings(compression_type="brotli")
    with pytest.raises(ValidationError):
        KafkaSettings(partitions=0)


def test_settings_read_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_PARTITIONS", "12")
    monkeypatch.setenv("STREAMING_GOLD_WATERMARK", "45 seconds")
    assert KafkaSettings().partitions == 12
    assert StreamingSettings().gold_watermark == "45 seconds"


def test_streaming_window_parsing() -> None:
    settings = StreamingSettings(
        tumbling_windows="10 seconds, 1 minute",
        sliding_windows="5 minutes/1 minute,10 minutes/2 minutes",
    )
    assert settings.tumbling_window_list == ["10 seconds", "1 minute"]
    assert settings.sliding_window_list == [("5 minutes", "1 minute"), ("10 minutes", "2 minutes")]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"sliding_windows": "1 minute/5 minutes"},  # slide longer than window
        {"sliding_windows": "5 minutes"},  # missing slide
        {"tumbling_windows": "10 sekunden"},
        {"gold_watermark": "soon"},
        {"starting_offsets": "middle"},
    ],
)
def test_streaming_settings_reject_invalid(kwargs: dict[str, str]) -> None:
    with pytest.raises(ValidationError):
        StreamingSettings(**kwargs)


def test_lakehouse_paths(tmp_path) -> None:
    lake = LakehouseSettings(root=tmp_path)
    assert Path(lake.silver_events) == tmp_path / "delta" / "silver" / "events"
    assert Path(lake.gold_anomalies) == tmp_path / "delta" / "gold" / "anomalies"
    assert Path(lake.checkpoint("q")) == tmp_path / "checkpoints" / "q"
    with pytest.raises(ValueError):
        lake.table("platinum", "x")
