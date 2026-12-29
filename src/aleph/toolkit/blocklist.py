from typing import Iterable, Optional, Union

Blocklist = Union[Iterable[str], str, None]


def _normalize_address(address: str) -> str:
    stripped = address.strip()
    if stripped.lower().startswith("0x"):
        return stripped.lower()
    return stripped


def is_blocked_address(address: str, blocked_addresses: Blocklist) -> bool:
    """
    Check whether an address is in the node's blocklist.

    EVM-style addresses are compared case-insensitively and surrounding
    whitespace is ignored, so configuration values may be checksummed or
    lowercase. Other address formats, such as case-sensitive base58 addresses,
    are compared case-sensitively after trimming whitespace.
    """
    normalized_address = _normalize_address(address)
    if isinstance(blocked_addresses, str):
        blocked_addresses = [blocked_addresses]
    return any(
        _normalize_address(blocked_address) == normalized_address
        for blocked_address in blocked_addresses or ()
    )


def is_blocked_sender(sender: str, blocked_senders: Blocklist) -> bool:
    """Backwards-compatible alias for :func:`is_blocked_address`."""
    return is_blocked_address(sender, blocked_senders)


def first_blocked_address(
    sender: Optional[str],
    owner: Optional[str],
    blocked_addresses: Blocklist,
) -> Optional[str]:
    """Return the first blocked address among the message sender and owner."""
    if sender is not None and is_blocked_address(sender, blocked_addresses):
        return sender
    if owner is not None and is_blocked_address(owner, blocked_addresses):
        return owner
    return None
