from aleph.toolkit.blocklist import (
    first_blocked_address,
    is_blocked_address,
    is_blocked_sender,
)


def test_is_blocked_sender_is_case_insensitive():
    assert is_blocked_sender("0xAbCdEf", ["0xabcdef"])


def test_is_blocked_sender_ignores_surrounding_whitespace():
    assert is_blocked_sender("  0xAbCdEf  ", [" 0xabcdef "])


def test_is_blocked_sender_accepts_a_single_address():
    assert is_blocked_sender("0xAbCdEf", "0xabcdef")


def test_is_blocked_sender_returns_false_for_unlisted_sender():
    assert not is_blocked_sender("0xabcdef", ["0x123456"])


def test_is_blocked_sender_returns_false_for_empty_blocklist():
    assert not is_blocked_sender("0xabcdef", [])


def test_is_blocked_sender_accepts_none():
    assert not is_blocked_sender("0xabcdef", None)


def test_non_evm_addresses_preserve_case():
    assert is_blocked_address("AbCdEf123", ["AbCdEf123"])
    assert not is_blocked_address("AbCdEf123", ["abcdef123"])
    assert not is_blocked_address("abcdef123", ["AbCdEf123"])


def test_first_blocked_address_checks_sender_and_owner():
    assert (
        first_blocked_address(
            sender="0xAbCdEf",
            owner="0x111111",
            blocked_addresses=["0xabcdef"],
        )
        == "0xAbCdEf"
    )
    assert (
        first_blocked_address(
            sender="0x222222",
            owner="0xCaFeBaBe",
            blocked_addresses=["0xcafebabe"],
        )
        == "0xCaFeBaBe"
    )
    assert (
        first_blocked_address(
            sender="0x222222",
            owner="0x333333",
            blocked_addresses=["0xabcdef"],
        )
        is None
    )
