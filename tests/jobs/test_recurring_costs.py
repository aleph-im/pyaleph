import datetime as dt
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
from aleph_message.models import Chain, ItemType, MessageType, PaymentType

from aleph.db.accessors.cost import get_total_costs_for_address_grouped_by_message
from aleph.db.models import ChainTxDb, MessageDb, MessageStatusDb
from aleph.db.models.account_costs import AccountCostsDb
from aleph.db.models.cron_jobs import CronJobDb
from aleph.jobs.cron import balance_job, credit_balance_job
from aleph.toolkit.constants import DAY, STORE_AND_PROGRAM_COST_CUTOFF_HEIGHT
from aleph.toolkit.timestamp import utc_now
from aleph.types.chain_sync import ChainSyncProtocol
from aleph.types.cost import CostType
from aleph.types.message_status import MessageStatus

CUTOFF = STORE_AND_PROGRAM_COST_CUTOFF_HEIGHT
OWNER = "0x" + "ab" * 20
OLD = "11" * 32
NEW = "22" * 32


def _resource(session, key, payment, heights, status=MessageStatus.PROCESSED):
    now = utc_now()
    confirmations = [
        ChainTxDb(
            hash=f"0x{key[:62]}{i:02x}",
            chain=Chain.ETH,
            height=height,
            datetime=now,
            publisher=OWNER,
            protocol=ChainSyncProtocol.OFF_CHAIN_SYNC,
            protocol_version=1,
            content="test",
        )
        for i, height in enumerate(heights)
    ]
    session.add(
        MessageDb(
            item_hash=key,
            sender=OWNER,
            chain=Chain.ETH,
            type=MessageType.instance,
            item_type=ItemType.inline,
            time=now,
            size=100,
            content={"address": OWNER, "payment": {"type": payment.value}},
            confirmations=confirmations,
            status_value=status,
        )
    )
    session.flush()
    session.add(MessageStatusDb(item_hash=key, status=status, reception_time=now))
    # Equal genuine line items must survive deduplication of confirmations.
    for name in ("compute", "disk"):
        session.add(
            AccountCostsDb(
                owner=OWNER,
                item_hash=key,
                type=CostType.EXECUTION,
                name=name,
                payment_type=payment,
                cost_hold=Decimal(3),
                cost_credit=Decimal(2),
                cost_stream=Decimal(0),
            )
        )
    session.flush()


async def _decisions(session_factory, monkeypatch, payment, funds):
    if payment == PaymentType.hold:
        module, job_type = balance_job, balance_job.BalanceCronJob
        updated, balance = "get_updated_balance_accounts", "get_total_balance"
    else:
        module, job_type = credit_balance_job, credit_balance_job.CreditBalanceCronJob
        updated, balance = "get_updated_credit_balance_accounts", "get_credit_balance"
    monkeypatch.setattr(module, updated, lambda *_: [OWNER])
    monkeypatch.setattr(module, balance, lambda *_: funds)
    job = job_type(session_factory, 0, dt.timedelta(days=1))
    delete = AsyncMock(return_value=1)
    recover = AsyncMock(return_value=1)
    monkeypatch.setattr(job, "delete_messages", delete)
    monkeypatch.setattr(job, "recover_messages", recover)
    now = utc_now()
    await job.run(now, CronJobDb(id="test", interval=1, last_run=now))
    return tuple(
        [key for call in action.await_args_list for key in call.args[1]]
        for action in (delete, recover)
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payment,required", [(PaymentType.hold, 6), (PaymentType.credit, 4 * DAY)]
)
@pytest.mark.parametrize(
    "heights", [(CUTOFF,), (CUTOFF, CUTOFF), (CUTOFF, CUTOFF + 1), (CUTOFF - 1, CUTOFF)]
)
async def test_one_resource_per_message(
    session_factory, monkeypatch, payment, required, heights
):
    with session_factory() as session:
        _resource(session, NEW, payment, heights)
        _resource(session, OLD, payment, ())
        session.commit()
        rows = get_total_costs_for_address_grouped_by_message(session, OWNER, payment)
        assert [(key, height, cost) for key, height, cost, _ in rows] == [
            (NEW, max(heights), 6 if payment == PaymentType.hold else 4)
        ]
    assert await _decisions(session_factory, monkeypatch, payment, required) == ([], [])
    assert await _decisions(session_factory, monkeypatch, payment, required - 1) == (
        [NEW],
        [],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("order", [(OLD, NEW), (NEW, OLD)])
@pytest.mark.parametrize("status", [MessageStatus.PROCESSED, MessageStatus.REMOVING])
async def test_legacy_hold_does_not_consume_balance(
    session_factory, monkeypatch, order, status
):
    with session_factory() as session:
        for key in order:
            if key == OLD:
                _resource(session, OLD, PaymentType.hold, (CUTOFF - 1,), status)
            else:
                _resource(session, NEW, PaymentType.hold, (CUTOFF,))
        session.commit()
    recovery = [OLD] if status == MessageStatus.REMOVING else []
    assert await _decisions(session_factory, monkeypatch, PaymentType.hold, 6) == (
        [],
        recovery,
    )
    assert await _decisions(session_factory, monkeypatch, PaymentType.hold, 5) == (
        [NEW],
        recovery,
    )


@pytest.mark.asyncio
async def test_credit_preserves_cost_order_and_has_no_hold_cutoff(
    session_factory, monkeypatch
):
    with session_factory() as session:
        _resource(session, NEW, PaymentType.credit, (CUTOFF - 2, CUTOFF - 1))
        _resource(session, OLD, PaymentType.credit, (CUTOFF,))
        session.commit()
    assert await _decisions(
        session_factory, monkeypatch, PaymentType.credit, 4 * DAY
    ) == ([OLD], [])
