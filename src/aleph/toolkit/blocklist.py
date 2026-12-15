from typing import Iterable, Union


def is_blocked_sender(
    sender: str, blocked_senders: Union[Iterable[str], str, None]
) -> bool:
    """
    Check whether a message sender is in the node's blocklist.

    Addresses are compared case-insensitively and surrounding whitespace is
    ignored, so EVM configuration values may be checksummed or lowercase.
    Lowercasing is lossy for case-sensitive base58 addresses (SOL, TEZ); this
    helper is primarily intended for EVM-style addresses.
    """
    normalized_sender = sender.strip().lower()
    if isinstance(blocked_senders, str):
        blocked_senders = [blocked_senders]
    return any(
        blocked_sender.strip().lower() == normalized_sender
        for blocked_sender in blocked_senders or ()
    )
