import datetime as dt
import json
from unittest.mock import Mock

import pytest
from aleph_message.models import Chain
from eth_utils import to_checksum_address

from aleph.db.models import AlephBalanceDb, AlephCreditBalanceDb
from aleph.web.controllers import accounts

CHECKSUM = to_checksum_address("0x" + "ab" * 20)
LOWER = CHECKSUM.lower()


def _lot(address, amount):
    return AlephCreditBalanceDb(
        address=address,
        credit_ref="cd" * 32,
        credit_index=0,
        amount_remaining=amount,
        message_timestamp=dt.datetime.now(dt.UTC),
    )


async def _read(session_factory, monkeypatch, address, details=False):
    monkeypatch.setattr(
        accounts, "get_session_factory_from_request", lambda request: session_factory
    )
    request = Mock(
        match_info={"address": address},
        query={"include_credit_details": str(details).lower()},
    )
    response = await accounts.get_account_balance(request)
    assert response.status == 200
    return json.loads(response.text)


@pytest.mark.asyncio
@pytest.mark.parametrize("details", [True, False])
@pytest.mark.parametrize("stored,requested", [(CHECKSUM, LOWER), (LOWER, CHECKSUM)])
async def test_balance_lookup_uses_one_record(
    session_factory, monkeypatch, stored, requested, details
):
    with session_factory() as session:
        session.add(_lot(stored, 123))
        session.commit()
    data = await _read(session_factory, monkeypatch, requested, details)
    assert data["credit_balance"] == 123
    assert data["address"] == stored
    if details:
        assert data["credit_balance_details"] == [
            {"expiration_date": None, "amount": 123}
        ]


@pytest.mark.asyncio
async def test_explicit_zero_keeps_its_own_key(session_factory, monkeypatch):
    with session_factory() as session:
        session.add_all([_lot(CHECKSUM, 123), _lot(LOWER, 0)])
        session.commit()
    data = await _read(session_factory, monkeypatch, LOWER)
    assert data["credit_balance"] == 0
    assert data["address"] == LOWER


@pytest.mark.asyncio
async def test_never_mix_separate_balance_and_credit_keys(session_factory, monkeypatch):
    with session_factory() as session:
        session.add(_lot(CHECKSUM, 123))
        session.add(
            AlephBalanceDb(
                id=101, address=LOWER, balance=40, chain=Chain.ETH, eth_height=1
            )
        )
        session.commit()
    data = await _read(session_factory, monkeypatch, LOWER)
    assert data["balance"] == 40
    assert data["credit_balance"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("address", ["AbC", "0xdeadbeef", "0x" + "01" * 20, LOWER])
async def test_absent_addresses_are_echoed(session_factory, monkeypatch, address):
    data = await _read(session_factory, monkeypatch, address)
    assert data["address"] == address
    assert data["credit_balance"] == 0


@pytest.mark.asyncio
async def test_invalid_mixed_case_is_not_repaired(session_factory, monkeypatch):
    with session_factory() as session:
        session.add(_lot(CHECKSUM, 123))
        session.commit()
    invalid = "0xaB" + "ab" * 19
    data = await _read(session_factory, monkeypatch, invalid)
    assert data["address"] == invalid
    assert data["credit_balance"] == 0
