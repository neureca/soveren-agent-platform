import asyncio

from soveren_agent_platform.conversation_history import SQLiteConversationHistoryStore
from soveren_agent_platform.storage import bootstrap_platform_storage


def test_author_search_uses_latest_profile_within_conversation(tmp_path):
    async def run():
        db = tmp_path / "app.db"
        await bootstrap_platform_storage(db)
        history = await SQLiteConversationHistoryStore.open(db)
        try:
            async def record(message_id, author_id, name, **overrides):
                await history.record(**{
                    "tenant_id": "test", "source_id": "group", "channel": "telegram",
                    "direction": "inbound", "text": "message", "source_message_id": message_id,
                    "occurred_at": 100, "author_id": author_id, "author_display_name": name,
                    **overrides,
                })

            await record("message-1", "101", "Старое имя", author_username="old")
            await record("message-2", "101", "Евгений", author_username="new")
            await record("message-3", "102", "Евгений", source_id="other")
            await record("message-4", "103", "Евгений", tenant_id="other")
            await record("message-5", "104", "Евгений", direction="outbound")
            await record("message-6", "105", "Иван")
            scope = {"tenant_id": "test", "source_id": "group", "channel": "telegram"}

            assert [(item.author_id, item.username) for item in (
                await history.find_authors(**scope, query="ЕВГЕНИЙ")
            )] == [("101", "new")]
            assert not await history.find_authors(**scope, query="Старое имя")
            assert not await history.find_authors(**scope, query="missing", include_ids=("102",))
            assert [item.author_id for item in await history.find_authors(
                **scope, query="missing", include_ids=("105",), limit=1,
            )] == ["105"]
        finally:
            await history.close()

    asyncio.run(run())
