import pytest
from assistant_plugin.storage.session_store import InMemorySessionStore
from assistant_plugin.storage.prompt_cache import PromptCache
from assistant_plugin.storage.audit_store import SQLiteAuditStore
from assistant_plugin.models.audit import AuditRecord


async def test_session_store_set_get():
    store = InMemorySessionStore(max_exchanges=5, ttl_seconds=60)
    store.set("sess1", "key", "value")
    assert store.get("sess1", "key") == "value"


async def test_session_store_history_cap():
    store = InMemorySessionStore(max_exchanges=3, ttl_seconds=60)
    for i in range(10):
        store.append_exchange("sess1", {"user": f"msg{i}", "assistant": f"reply{i}"})
    history = store.get_history("sess1")
    assert len(history) <= 3


async def test_session_store_confirmation_token():
    store = InMemorySessionStore(max_exchanges=20, ttl_seconds=60)
    token = store.store_confirmation_token("sess1", {"action": "retry"}, ttl_seconds=300)
    payload = store.consume_confirmation_token("sess1", token)
    assert payload == {"action": "retry"}
    assert store.consume_confirmation_token("sess1", token) is None


async def test_prompt_cache_hit():
    cache = PromptCache(default_ttl_seconds=60)
    cache.set("key1", "result1")
    assert cache.get("key1") == "result1"


async def test_prompt_cache_miss():
    cache = PromptCache(default_ttl_seconds=60)
    assert cache.get("nonexistent") is None


async def test_audit_store_write_query(tmp_path):
    db_path = str(tmp_path / "test_audit.db")
    store = SQLiteAuditStore(db_path=db_path)
    await store.initialize()
    record = AuditRecord(session_id="sess1", intent="fact_lookup", model_name="claude-haiku-4-5")
    await store.write(record)
    results = await store.query(session_id="sess1", limit=10)
    assert len(results) == 1
    assert results[0].intent == "fact_lookup"
    await store.close()
