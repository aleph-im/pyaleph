import datetime as dt
import hashlib
import json
import logging
from typing import Any, Dict, Optional, Sequence

import pytest
from aleph_message.models import ItemHash
from configmanager import Config
from in_memory_storage_engine import InMemoryStorageEngine
from message_test_helpers import (
    make_validated_message_from_dict,
    process_pending_messages,
)
from more_itertools import one

from aleph.db.accessors.balances import (
    get_credit_balance,
    update_credit_balances_distribution as update_credit_balances_distribution_db,
)
from aleph.db.accessors.messages import get_message_status
from aleph.db.models import (
    AggregateDb,
    AggregateElementDb,
    AlephCreditHistoryDb,
    MessageDb,
    PendingMessageDb,
    PostDb,
)
from aleph.handlers.content.post import PostMessageHandler
from aleph.handlers.message_handler import MessageHandler
from aleph.jobs.process_pending_messages import PendingMessageProcessor
from aleph.storage import StorageService
from aleph.types.db_session import DbSession, DbSessionFactory
from aleph.types.message_processing_result import ProcessedMessage, RejectedMessage
from aleph.types.message_status import (
    BlockedSender,
    ErrorCode,
    InvalidMessageFormat,
    MessageOrigin,
    MessageStatus,
)

OWNER = "0xAbCdEf0123456789AbCdEf0123456789AbCdEf01"
DELEGATE = "0x1234567890aBcDeF1234567890AbCdEf12345678"
ALLOWED = "0x2222222222222222222222222222222222222222"
BLOCKED_RECIPIENT = "0xAbCdEf0123456789AbCdEf0123456789AbCdEf01"
DISTRIBUTOR = "0x3333333333333333333333333333333333333333"
REGULAR_SENDER = "0x4444444444444444444444444444444444444444"
CREDIT_WHITELIST = [DISTRIBUTOR]
NON_CREDIT_POST_TYPE = "blocklist-test-post"
FAKE_SIG = "0x" + "00" * 65


def _inline_post_dict(
    *,
    sender: str,
    owner: str,
    item_hash: Optional[str] = None,
    channel: str = "TEST",
) -> Dict[str, Any]:
    content = {
        "address": owner,
        "time": 1700000000.0,
        "type": NON_CREDIT_POST_TYPE,
        "content": {"title": "blocked account test"},
    }
    item_content = json.dumps(content, separators=(",", ":"))
    computed_hash = hashlib.sha256(item_content.encode()).hexdigest()
    return {
        "chain": "ETH",
        "channel": channel,
        "sender": sender,
        "type": "POST",
        "time": 1700000000.0,
        "item_type": "inline",
        "item_content": item_content,
        "item_hash": item_hash or computed_hash,
        "signature": FAKE_SIG,
    }


def _storage_post_dict(*, sender: str, owner: str) -> tuple[Dict[str, Any], bytes]:
    content = {
        "address": owner,
        "time": 1700000000.0,
        "type": NON_CREDIT_POST_TYPE,
        "content": {"title": "non-inline blocked owner test"},
    }
    raw_content = json.dumps(content, separators=(",", ":")).encode()
    item_hash = hashlib.sha256(raw_content).hexdigest()
    message = {
        "chain": "ETH",
        "channel": "TEST",
        "sender": sender,
        "type": "POST",
        "time": 1700000000.0,
        "item_type": "storage",
        "item_hash": item_hash,
        "signature": FAKE_SIG,
    }
    return message, raw_content


def _pending_message(
    message_dict: Dict[str, Any],
    *,
    fetched: bool = True,
    origin: MessageOrigin = MessageOrigin.P2P,
) -> PendingMessageDb:
    return PendingMessageDb.from_message_dict(
        message_dict,
        reception_time=dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc),
        fetched=fetched,
        check_message=False,
        origin=origin,
    )


def _insert_security_aggregate(
    session: DbSession, owner: str, authorizations: list[dict]
) -> None:
    aggregate_dt = dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc)
    aggregate_content = {"authorizations": authorizations}
    revision_hash = owner.lower().removeprefix("0x").ljust(64, "0")
    session.add(
        AggregateDb(
            key="security",
            owner=owner,
            content=aggregate_content,
            creation_datetime=aggregate_dt,
            last_revision=AggregateElementDb(
                item_hash=revision_hash,
                key="security",
                owner=owner,
                content=aggregate_content,
                creation_datetime=aggregate_dt,
            ),
            dirty=False,
        )
    )
    session.commit()


async def _run_queued_message(
    message_processor: PendingMessageProcessor,
    pending_message: PendingMessageDb,
) -> list:
    with message_processor.session_factory() as session:
        return list(
            await process_pending_messages(
                message_processor=message_processor,
                pending_messages=[pending_message],
                session=session,
            )
        )


def _credit_message(
    *,
    sender: str,
    content_type: str,
    content: Dict[str, Any],
    msg_hash: str,
) -> MessageDb:
    item_content = json.dumps(
        {
            "address": sender,
            "time": 1700000000.0,
            "content": content,
            "type": content_type,
        }
    )
    return make_validated_message_from_dict(
        {
            "chain": "ETH",
            "item_hash": msg_hash,
            "sender": sender,
            "type": "POST",
            "channel": "ALEPH_CREDIT",
            "item_content": item_content,
            "item_type": "inline",
            "signature": FAKE_SIG,
            "time": 1700000000.0,
        }
    )


def _credit_handler(config: Config, whitelist: Sequence[str]) -> PostMessageHandler:
    return PostMessageHandler(
        balances_addresses=[],
        balances_post_type="balance",
        credit_balances_addresses=list(whitelist),
        credit_balances_post_types=[
            "aleph_credit_distribution",
            "aleph_credit_transfer",
            "aleph_credit_expense",
        ],
        credit_balances_channels=["ALEPH_CREDIT"],
        scoring_addresses=[],
        scoring_channel="not-a-scoring-channel",
        scoring_metrics_post_type="not-a-scoring-post-type",
        config=config,
    )


def _distribution_entry(address: str, amount: int) -> Dict[str, Any]:
    return {
        "address": address,
        "amount": amount,
        "price": "1.0",
        "tx_hash": "0xtx",
        "provider": "test",
        "origin": "test",
        "ref": "ref",
        "payment_method": "crypto",
    }


@pytest.mark.asyncio
async def test_blocked_owner_cannot_act_through_delegate(
    mock_config: Config,
    session_factory: DbSessionFactory,
    message_processor: PendingMessageProcessor,
):
    mock_config.aleph.blocked_senders.value = [OWNER.lower()]
    message_dict = _inline_post_dict(sender=DELEGATE, owner=OWNER)
    pending_message = _pending_message(message_dict)

    with session_factory() as session:
        _insert_security_aggregate(
            session,
            owner=OWNER,
            authorizations=[
                {
                    "address": DELEGATE,
                    "types": ["POST"],
                    "post_types": [NON_CREDIT_POST_TYPE],
                    "channels": ["TEST"],
                }
            ],
        )

    results = await _run_queued_message(message_processor, pending_message)

    result = one(results)
    assert isinstance(result, RejectedMessage)
    assert result.error_code == ErrorCode.PERMISSION_DENIED

    with session_factory() as session:
        assert (
            get_message_status(session, ItemHash(pending_message.item_hash)).status
            == MessageStatus.REJECTED
        )
        assert (
            session.query(MessageDb)
            .filter_by(item_hash=pending_message.item_hash)
            .count()
            == 0
        )
        assert (
            session.query(PostDb).filter_by(item_hash=pending_message.item_hash).count()
            == 0
        )
        assert session.query(PendingMessageDb).count() == 0


@pytest.mark.asyncio
async def test_blocked_delegate_cannot_act_for_unblocked_owner(
    mock_config: Config,
    session_factory: DbSessionFactory,
    message_processor: PendingMessageProcessor,
):
    unblocked_owner = "0x5555555555555555555555555555555555555555"
    mock_config.aleph.blocked_senders.value = [DELEGATE.lower()]
    message_dict = _inline_post_dict(sender=DELEGATE, owner=unblocked_owner)
    pending_message = _pending_message(message_dict)

    with session_factory() as session:
        _insert_security_aggregate(
            session,
            owner=unblocked_owner,
            authorizations=[
                {
                    "address": DELEGATE,
                    "types": ["POST"],
                    "post_types": [NON_CREDIT_POST_TYPE],
                    "channels": ["TEST"],
                }
            ],
        )

    results = await _run_queued_message(message_processor, pending_message)

    result = one(results)
    assert isinstance(result, RejectedMessage)
    assert result.error_code == ErrorCode.PERMISSION_DENIED

    with session_factory() as session:
        assert (
            session.query(MessageDb)
            .filter_by(item_hash=pending_message.item_hash)
            .count()
            == 0
        )
        assert (
            session.query(PostDb).filter_by(item_hash=pending_message.item_hash).count()
            == 0
        )


@pytest.mark.asyncio
async def test_blocked_owner_cannot_receive_or_send_credits_via_delegate(
    mock_config: Config,
    session_factory: DbSessionFactory,
    message_processor: PendingMessageProcessor,
):
    mock_config.aleph.blocked_senders.value = [OWNER.lower()]
    message_dict = _inline_post_dict(
        sender=DELEGATE, owner=OWNER, channel="ALEPH_CREDIT"
    )
    content = json.loads(message_dict["item_content"])
    content["type"] = "aleph_credit_transfer"
    content["content"] = {
        "transfer": {"credits": [{"address": ALLOWED, "amount": 100}]}
    }
    item_content = json.dumps(content, separators=(",", ":"))
    message_dict["item_content"] = item_content
    message_dict["item_hash"] = hashlib.sha256(item_content.encode()).hexdigest()
    pending_message = _pending_message(message_dict)

    with session_factory() as session:
        _insert_security_aggregate(
            session,
            owner=OWNER,
            authorizations=[
                {
                    "address": DELEGATE,
                    "types": ["POST"],
                    "post_types": ["aleph_credit_transfer"],
                    "channels": ["ALEPH_CREDIT"],
                }
            ],
        )

    results = await _run_queued_message(message_processor, pending_message)

    result = one(results)
    assert isinstance(result, RejectedMessage)
    assert result.error_code == ErrorCode.PERMISSION_DENIED

    with session_factory() as session:
        assert (
            session.query(AlephCreditHistoryDb)
            .filter_by(credit_ref=pending_message.item_hash)
            .count()
            == 0
        )
        assert get_credit_balance(session, ALLOWED) == 0
        assert get_credit_balance(session, OWNER) == 0


@pytest.mark.asyncio
async def test_non_inline_message_with_blocked_owner_rejected_after_fetch(
    mock_config: Config,
    session_factory: DbSessionFactory,
    mocker,
):
    mock_config.aleph.blocked_senders.value = [OWNER.lower()]
    message_dict, raw_content = _storage_post_dict(sender=DELEGATE, owner=OWNER)
    storage_engine = InMemoryStorageEngine(
        files={message_dict["item_hash"]: raw_content}
    )
    storage_service = StorageService(
        storage_engine=storage_engine,
        ipfs_service=mocker.AsyncMock(),
        node_cache=mocker.AsyncMock(),
    )
    message_handler = MessageHandler(
        signature_verifier=mocker.AsyncMock(),
        storage_service=storage_service,
        config=mock_config,
    )
    pending_message = _pending_message(message_dict)

    with session_factory() as session:
        with pytest.raises(BlockedSender):
            await message_handler.process(
                session=session, pending_message=pending_message
            )
        session.rollback()

    with session_factory() as session:
        assert (
            session.query(MessageDb)
            .filter_by(item_hash=pending_message.item_hash)
            .count()
            == 0
        )
        assert (
            session.query(PostDb).filter_by(item_hash=pending_message.item_hash).count()
            == 0
        )


@pytest.mark.asyncio
async def test_queued_blocked_sender_rejected_at_processing_time(
    mock_config: Config,
    session_factory: DbSessionFactory,
    message_processor: PendingMessageProcessor,
):
    blocked_sender = "0x6666666666666666666666666666666666666666"
    mock_config.aleph.blocked_senders.value = [blocked_sender.lower()]
    message_dict = _inline_post_dict(sender=blocked_sender, owner=blocked_sender)
    pending_message = _pending_message(message_dict)

    results = await _run_queued_message(message_processor, pending_message)

    result = one(results)
    assert isinstance(result, RejectedMessage)
    assert result.error_code == ErrorCode.PERMISSION_DENIED

    with session_factory() as session:
        assert (
            get_message_status(session, ItemHash(pending_message.item_hash)).status
            == MessageStatus.REJECTED
        )
        assert session.query(PendingMessageDb).count() == 0
        assert (
            session.query(MessageDb)
            .filter_by(item_hash=pending_message.item_hash)
            .count()
            == 0
        )


@pytest.mark.asyncio
async def test_queued_blocked_onchain_replay_is_still_processed(
    mock_config: Config,
    session_factory: DbSessionFactory,
    message_processor: PendingMessageProcessor,
):
    blocked_sender = "0x7777777777777777777777777777777777777777"
    mock_config.aleph.blocked_senders.value = [blocked_sender.lower()]
    message_dict = _inline_post_dict(sender=blocked_sender, owner=blocked_sender)
    pending_message = _pending_message(message_dict, origin=MessageOrigin.ONCHAIN)

    results = await _run_queued_message(message_processor, pending_message)

    result = one(results)
    assert isinstance(result, ProcessedMessage)
    with session_factory() as session:
        assert (
            session.query(MessageDb)
            .filter_by(item_hash=pending_message.item_hash)
            .count()
            == 1
        )


@pytest.mark.asyncio
async def test_queued_credit_transfer_with_blocked_recipient_rejected_atomically(
    mock_config: Config,
    session_factory: DbSessionFactory,
    message_processor: PendingMessageProcessor,
):
    mock_config.aleph.blocked_senders.value = [BLOCKED_RECIPIENT.lower()]
    mock_config.aleph.credit_balances.addresses.value = [DISTRIBUTOR]
    content = {
        "address": DISTRIBUTOR,
        "time": 1700000000.0,
        "type": "aleph_credit_transfer",
        "content": {
            "transfer": {
                "credits": [
                    {"address": ALLOWED, "amount": 10},
                    {"address": BLOCKED_RECIPIENT, "amount": 20},
                ]
            }
        },
    }
    item_content = json.dumps(content, separators=(",", ":"))
    message_dict = {
        "chain": "ETH",
        "channel": "ALEPH_CREDIT",
        "sender": DISTRIBUTOR,
        "type": "POST",
        "time": 1700000000.0,
        "item_type": "inline",
        "item_content": item_content,
        "item_hash": hashlib.sha256(item_content.encode()).hexdigest(),
        "signature": FAKE_SIG,
    }
    pending_message = _pending_message(message_dict)

    results = await _run_queued_message(message_processor, pending_message)

    result = one(results)
    assert isinstance(result, RejectedMessage)
    assert result.error_code == ErrorCode.INVALID_FORMAT

    with session_factory() as session:
        assert (
            get_message_status(session, ItemHash(pending_message.item_hash)).status
            == MessageStatus.REJECTED
        )
        assert (
            session.query(PostDb).filter_by(item_hash=pending_message.item_hash).count()
            == 0
        )
        assert (
            session.query(AlephCreditHistoryDb)
            .filter_by(credit_ref=pending_message.item_hash)
            .count()
            == 0
        )
        assert get_credit_balance(session, ALLOWED) == 0
        assert get_credit_balance(session, BLOCKED_RECIPIENT) == 0


@pytest.mark.asyncio
async def test_credit_transfer_with_blocked_recipient_rejected_atomically(
    mock_config: Config,
    session_factory: DbSessionFactory,
):
    mock_config.aleph.blocked_senders.value = [BLOCKED_RECIPIENT.lower()]
    handler = _credit_handler(mock_config, whitelist=CREDIT_WHITELIST)

    with session_factory() as session:
        update_credit_balances_distribution_db(
            session=session,
            credits_list=[_distribution_entry(REGULAR_SENDER, 1000)],
            token="ALEPH",
            chain="ETH",
            message_hash="seed_balance",
            message_timestamp=dt.datetime(2022, 1, 1, tzinfo=dt.timezone.utc),
        )
        session.commit()
        initial_balance = get_credit_balance(session, REGULAR_SENDER)

        transfer_message = _credit_message(
            sender=REGULAR_SENDER,
            content_type="aleph_credit_transfer",
            content={
                "transfer": {
                    "credits": [
                        {"address": ALLOWED, "amount": 10},
                        {"address": BLOCKED_RECIPIENT, "amount": 20},
                    ]
                }
            },
            msg_hash="a" * 64,
        )
        with pytest.raises(InvalidMessageFormat) as exc_info:
            await handler.process_post(session=session, message=transfer_message)
        assert "blocked" in str(exc_info.value.args[0][0]).lower()
        session.rollback()

        assert (
            session.query(AlephCreditHistoryDb).filter_by(credit_ref="a" * 64).count()
            == 0
        )
        assert get_credit_balance(session, REGULAR_SENDER) == initial_balance
        assert get_credit_balance(session, ALLOWED) == 0
        assert get_credit_balance(session, BLOCKED_RECIPIENT) == 0


@pytest.mark.asyncio
async def test_whitelisted_credit_transfer_to_blocked_recipient_rejected(
    mock_config: Config,
    session_factory: DbSessionFactory,
):
    mock_config.aleph.blocked_senders.value = [BLOCKED_RECIPIENT.lower()]
    handler = _credit_handler(mock_config, whitelist=CREDIT_WHITELIST)

    with session_factory() as session:
        transfer_message = _credit_message(
            sender=DISTRIBUTOR,
            content_type="aleph_credit_transfer",
            content={
                "transfer": {"credits": [{"address": BLOCKED_RECIPIENT, "amount": 100}]}
            },
            msg_hash="b" * 64,
        )
        with pytest.raises(InvalidMessageFormat):
            await handler.process_post(session=session, message=transfer_message)
        session.rollback()

        assert (
            session.query(AlephCreditHistoryDb).filter_by(credit_ref="b" * 64).count()
            == 0
        )
        assert get_credit_balance(session, BLOCKED_RECIPIENT) == 0


@pytest.mark.asyncio
async def test_credit_distribution_skips_blocked_recipient_with_audit_log(
    mock_config: Config,
    session_factory: DbSessionFactory,
    caplog,
):
    mock_config.aleph.blocked_senders.value = [BLOCKED_RECIPIENT.lower()]
    handler = _credit_handler(mock_config, whitelist=CREDIT_WHITELIST)
    allowed_one = "0x8888888888888888888888888888888888888888"
    allowed_two = "0x9999999999999999999999999999999999999999"

    with caplog.at_level(logging.WARNING, logger="aleph.handlers.content.post"):
        with session_factory() as session:
            distribution_message = _credit_message(
                sender=DISTRIBUTOR,
                content_type="aleph_credit_distribution",
                content={
                    "distribution": {
                        "credits": [
                            _distribution_entry(BLOCKED_RECIPIENT, 10),
                            _distribution_entry(allowed_one, 20),
                            _distribution_entry(allowed_two, 30),
                        ],
                        "token": "ALEPH",
                        "chain": "ETH",
                    }
                },
                msg_hash="c" * 64,
            )
            await handler.process_post(session=session, message=distribution_message)
            session.commit()

            records = (
                session.query(AlephCreditHistoryDb).filter_by(credit_ref="c" * 64).all()
            )
            assert {record.address for record in records} == {
                allowed_one,
                allowed_two,
            }
            assert [record.credit_index for record in records] == [1, 2]
            assert get_credit_balance(session, BLOCKED_RECIPIENT) == 0
            assert get_credit_balance(session, allowed_one) > 0
            assert get_credit_balance(session, allowed_two) > 0

    assert "Skipping credit distribution to blocked account" in caplog.text
    assert BLOCKED_RECIPIENT in caplog.text
    assert "c" * 64 in caplog.text


@pytest.mark.asyncio
async def test_credit_distribution_all_blocked_applies_nothing(
    mock_config: Config,
    session_factory: DbSessionFactory,
):
    mock_config.aleph.blocked_senders.value = [BLOCKED_RECIPIENT.lower()]
    handler = _credit_handler(mock_config, whitelist=CREDIT_WHITELIST)

    with session_factory() as session:
        distribution_message = _credit_message(
            sender=DISTRIBUTOR,
            content_type="aleph_credit_distribution",
            content={
                "distribution": {
                    "credits": [_distribution_entry(BLOCKED_RECIPIENT, 10)],
                    "token": "ALEPH",
                    "chain": "ETH",
                }
            },
            msg_hash="d" * 64,
        )
        await handler.process_post(session=session, message=distribution_message)
        session.commit()

        assert (
            session.query(AlephCreditHistoryDb).filter_by(credit_ref="d" * 64).count()
            == 0
        )
        assert get_credit_balance(session, BLOCKED_RECIPIENT) == 0
