import pytest

from sfsync import config as config_mod
from sfsync.sinks import Sink, TopicLock, sink_class
from sfsync.sinks.postgres import PostgresSink, PostgresTopicLock


def test_postgres_is_the_builtin_sink():
    cls = sink_class("postgres")
    assert cls is PostgresSink
    assert issubclass(cls, Sink) and not cls.__abstractmethods__
    assert issubclass(PostgresTopicLock, TopicLock) and not PostgresTopicLock.__abstractmethods__


def test_unknown_sink_type_is_rejected():
    with pytest.raises(ValueError, match="unknown target type 'nope'"):
        sink_class("nope")


def test_incomplete_sink_cannot_be_instantiated():
    class Half(Sink):
        pass

    with pytest.raises(TypeError):
        Half()


BASE = "salesforce: {login_url: 'https://example.my.salesforce.com'}\ntopics: []\n"


def test_config_reads_target_section(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(BASE + "target: {type: postgres, dsn: 'postgresql://x', schema: mirror, options: {a: 1}}\n")
    cfg = config_mod.load(str(p))
    assert (cfg.target.type, cfg.target.dsn, cfg.target.schema, cfg.target.options) == \
        ("postgres", "postgresql://x", "mirror", {"a": 1})


def test_config_accepts_legacy_database_section(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(BASE + "database: {dsn: 'postgresql://x'}\n")
    cfg = config_mod.load(str(p))
    assert cfg.target.type == "postgres" and cfg.target.schema == "salesforce"


def test_config_rejects_unknown_target(tmp_path):
    p = tmp_path / "c.yaml"
    p.write_text(BASE + "target: {type: nope}\n")
    with pytest.raises(ValueError, match="unknown target type"):
        config_mod.load(str(p))


def test_example_config_loads(tmp_path, monkeypatch):
    from pathlib import Path
    monkeypatch.setenv("DATABASE_URL", "postgresql://x")
    cfg = config_mod.load(str(Path(__file__).parent.parent / "config.example.yaml"))
    assert cfg.target.type == "postgres" and cfg.topics[0].name == "/data/AccountChangeEvent"
