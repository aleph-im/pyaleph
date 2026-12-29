import hashlib
import json

import pytest
from configmanager import Config

from aleph.db.accessors.messages import get_message_status
from aleph.db.models import PendingMessageDb, RejectedMessageDb
from aleph.handlers.message_handler import MessagePublisher
from aleph.storage import StorageService
from aleph.toolkit.timestamp import utc_now
from aleph.types.db_session import DbSessionFactory
from aleph.types.message_status import ErrorCode, MessageOrigin, MessageStatus

from .load_fixtures import load_fixture_message


@pytest.mark.asyncio
async def test_duplicated_pending_message(
    mocker,
    mock_config: Config,
    session_factory: DbSessionFactory,
    test_storage_service: StorageService,
):
    message = load_fixture_message("test-data-pending-messaging.json")

    message_publisher = MessagePublisher(
        session_factory=session_factory,
        storage_service=test_storage_service,
        config=mock_config,
        pending_message_exchange=mocker.AsyncMock(),
    )

    test1 = await message_publisher.add_pending_message(
        message_dict=message,
        reception_time=utc_now(),
        origin=MessageOrigin.P2P,
    )
    assert test1

    # Second call with same message should return None (duplicate detected via status)
    test2 = await message_publisher.add_pending_message(
        message_dict=message,
        reception_time=utc_now(),
        origin=MessageOrigin.P2P,
    )
    assert test2 is None

    # Only one pending message should exist
    with session_factory() as session:
        pending_messages = session.query(PendingMessageDb).count()
        assert pending_messages == 1


@pytest.mark.asyncio
async def test_add_pending_message_rejects_null_signature(
    mocker,
    mock_config: Config,
    session_factory: DbSessionFactory,
    test_storage_service: StorageService,
):
    message = load_fixture_message("test-data-pending-messaging.json")
    message["signature"] = None

    message_publisher = MessagePublisher(
        session_factory=session_factory,
        storage_service=test_storage_service,
        config=mock_config,
        pending_message_exchange=mocker.AsyncMock(),
    )

    result = await message_publisher.add_pending_message(
        message_dict=message,
        reception_time=utc_now(),
        origin=MessageOrigin.P2P,
    )

    assert result is None

    with session_factory() as session:
        assert session.query(PendingMessageDb).count() == 0

        status = get_message_status(session, message["item_hash"])
        assert status is not None
        assert status.status == MessageStatus.REJECTED

        rejected = session.get(RejectedMessageDb, message["item_hash"])
        assert rejected is not None
        assert rejected.error_code == ErrorCode.INVALID_SIGNATURE


@pytest.mark.asyncio
async def test_add_pending_message_drops_blocked_sender(
    mocker,
    mock_config: Config,
    session_factory: DbSessionFactory,
    test_storage_service: StorageService,
):
    message = load_fixture_message("test-data-pending-messaging.json")
    mock_config.aleph.blocked_senders.value = [message["sender"].lower()]

    message_publisher = MessagePublisher(
        session_factory=session_factory,
        storage_service=test_storage_service,
        config=mock_config,
        pending_message_exchange=mocker.AsyncMock(),
    )

    result = await message_publisher.add_pending_message(
        message_dict=message,
        reception_time=utc_now(),
        origin=MessageOrigin.P2P,
    )

    assert result is None

    with session_factory() as session:
        assert session.query(PendingMessageDb).count() == 0
        assert get_message_status(session, message["item_hash"]) is None


@pytest.mark.asyncio
async def test_add_pending_message_keeps_blocked_onchain_replay(
    mocker,
    mock_config: Config,
    session_factory: DbSessionFactory,
    test_storage_service: StorageService,
):
    message = load_fixture_message("test-data-pending-messaging.json")
    mock_config.aleph.blocked_senders.value = [message["sender"].lower()]

    message_publisher = MessagePublisher(
        session_factory=session_factory,
        storage_service=test_storage_service,
        config=mock_config,
        pending_message_exchange=mocker.AsyncMock(),
    )

    result = await message_publisher.add_pending_message(
        message_dict=message,
        reception_time=utc_now(),
        origin=MessageOrigin.ONCHAIN,
    )

    assert result is not None
    with session_factory() as session:
        assert session.query(PendingMessageDb).count() == 1


def _message_with_owner(message: dict, owner: str) -> dict:
    content = json.loads(message["item_content"])
    content["address"] = owner
    item_content = json.dumps(content, separators=(",", ":"))
    return {
        **message,
        "item_content": item_content,
        "item_hash": hashlib.sha256(item_content.encode()).hexdigest(),
    }


@pytest.mark.asyncio
async def test_add_pending_message_drops_blocked_owner(
    mocker,
    mock_config: Config,
    session_factory: DbSessionFactory,
    test_storage_service: StorageService,
):
    owner = "0xAbCdEf0123456789AbCdEf0123456789AbCdEf01"
    message = _message_with_owner(
        load_fixture_message("test-data-pending-messaging.json"), owner
    )
    mock_config.aleph.blocked_senders.value = [owner.lower()]

    message_publisher = MessagePublisher(
        session_factory=session_factory,
        storage_service=test_storage_service,
        config=mock_config,
        pending_message_exchange=mocker.AsyncMock(),
    )

    result = await message_publisher.add_pending_message(
        message_dict=message,
        reception_time=utc_now(),
        origin=MessageOrigin.P2P,
    )

    assert result is None

    with session_factory() as session:
        assert session.query(PendingMessageDb).count() == 0
        assert get_message_status(session, message["item_hash"]) is None


@pytest.mark.asyncio
async def test_add_pending_message_keeps_blocked_owner_onchain_replay(
    mocker,
    mock_config: Config,
    session_factory: DbSessionFactory,
    test_storage_service: StorageService,
):
    owner = "0xAbCdEf0123456789AbCdEf0123456789AbCdEf01"
    message = _message_with_owner(
        load_fixture_message("test-data-pending-messaging.json"), owner
    )
    mock_config.aleph.blocked_senders.value = [owner.lower()]

    message_publisher = MessagePublisher(
        session_factory=session_factory,
        storage_service=test_storage_service,
        config=mock_config,
        pending_message_exchange=mocker.AsyncMock(),
    )

    result = await message_publisher.add_pending_message(
        message_dict=message,
        reception_time=utc_now(),
        origin=MessageOrigin.ONCHAIN,
    )

    assert result is not None
    with session_factory() as session:
        assert session.query(PendingMessageDb).count() == 1
