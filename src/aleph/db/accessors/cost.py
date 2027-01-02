from decimal import Decimal
from typing import Iterable, List, Optional, Tuple

from aleph_message.models import PaymentType
from sqlalchemy import and_, asc, delete, exists, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.sql import Insert

from aleph.db.models import ChainTxDb, message_confirmations
from aleph.db.models.account_costs import AccountCostsDb
from aleph.db.models.files import FilePinDb, FilePinType, StoredFileDb
from aleph.db.models.messages import MessageStatusDb
from aleph.toolkit.constants import STORE_AND_PROGRAM_COST_CUTOFF_HEIGHT
from aleph.toolkit.costs import format_cost, format_cost_str
from aleph.types.cost import CostType
from aleph.types.db_session import DbSession
from aleph.types.message_status import MessageStatus


def get_total_cost_for_address(
    session: DbSession,
    address: str,
    payment_type: Optional[PaymentType] = PaymentType.hold,
) -> Decimal:
    """Get total cost for an address filtered by payment type.

    Uses get_costs_summary internally but returns a single Decimal value
    for the specified payment type.
    """
    summary = get_costs_summary(
        session=session,
        address=address,
        payment_type=payment_type,
    )

    if payment_type == PaymentType.superfluid:
        return format_cost(Decimal(summary["total_cost_stream"]))
    elif payment_type == PaymentType.credit:
        return format_cost(Decimal(summary["total_cost_credit"]))
    else:
        return format_cost(Decimal(summary["total_cost_hold"]))


def get_post_cutoff_total_cost_for_address(
    session: DbSession,
    address: str,
    payment_type: Optional[PaymentType] = PaymentType.hold,
) -> Decimal:
    """Total cost for an address, restricted to post-cutoff confirmed resources.

    Mirrors the balance cron job, which only removes messages whose
    confirmation height is at or after STORE_AND_PROGRAM_COST_CUTOFF_HEIGHT:
    costs of grandfathered (pre-cutoff or unconfirmed) resources do not count
    towards the balance required for new messages. Without this, ingestion
    and the reaper would disagree on what an address owes.
    """
    if payment_type == PaymentType.superfluid:
        cost_prop = AccountCostsDb.cost_stream
    elif payment_type == PaymentType.credit:
        cost_prop = AccountCostsDb.cost_credit
    else:
        cost_prop = AccountCostsDb.cost_hold

    post_cutoff_confirmation = exists(
        select(1)
        .where(message_confirmations.c.item_hash == AccountCostsDb.item_hash)
        .where(message_confirmations.c.tx_hash == ChainTxDb.hash)
        .where(ChainTxDb.height >= STORE_AND_PROGRAM_COST_CUTOFF_HEIGHT)
    )

    select_stmt = select(func.sum(cost_prop)).where(
        (AccountCostsDb.owner == address)
        & (AccountCostsDb.payment_type == payment_type)
        & post_cutoff_confirmation
    )
    total_cost = session.execute(select_stmt).scalar()
    return format_cost(Decimal(total_cost or 0))


def get_total_costs_for_address_grouped_by_message(
    session: DbSession,
    address: str,
    payment_type: Optional[PaymentType] = PaymentType.hold,
):
    if payment_type == PaymentType.hold:
        total_prop = AccountCostsDb.cost_hold
    elif payment_type == PaymentType.superfluid:
        total_prop = AccountCostsDb.cost_stream
    elif payment_type == PaymentType.credit:
        total_prop = AccountCostsDb.cost_credit
    else:
        total_prop = AccountCostsDb.cost_hold

    # Sum the account's line items before joining confirmations. A message
    # can be confirmed by multiple transactions, even at the same height.
    costs = (
        select(
            AccountCostsDb.item_hash,
            func.sum(total_prop).label("cost"),
            func.min(AccountCostsDb.id).label("first_id"),
        )
        .where(
            (AccountCostsDb.owner == address)
            & (AccountCostsDb.payment_type == payment_type)
        )
        .group_by(AccountCostsDb.item_hash)
        .subquery()
    )
    # An inner join excludes unconfirmed messages. MAX >= cutoff iff any
    # confirmation qualifies, matching get_post_cutoff_total_cost_for_address.
    select_stmt = (
        select(
            costs.c.item_hash,
            func.max(ChainTxDb.height),
            costs.c.cost,
            costs.c.first_id,
        )
        .select_from(costs)
        .join(
            message_confirmations,
            message_confirmations.c.item_hash == costs.c.item_hash,
        )
        .join(ChainTxDb, message_confirmations.c.tx_hash == ChainTxDb.hash)
        .group_by(costs.c.item_hash, costs.c.cost, costs.c.first_id)
        .order_by(asc(costs.c.first_id))
    )

    return (session.execute(select_stmt)).all()


def get_message_costs(session: DbSession, item_hash: str) -> Iterable[AccountCostsDb]:
    select_stmt = select(AccountCostsDb).where(AccountCostsDb.item_hash == item_hash)
    return (session.execute(select_stmt)).scalars().all()


# Types where the file size comes from the DB (via file_pins → files).
# For these, account_costs.ref is the item_hash of the linked STORE message,
# and file_pins.item_hash resolves to the actual file content hash.
# EXECUTION_INSTANCE_VOLUME_ROOTFS is intentionally excluded: its ref points to
# the parent base image STORE message, but the billed size is the allocated
# rootfs disk size (content.rootfs.size_mib), which must come from the message content.
_DB_SIZED_COST_TYPES = [
    CostType.STORAGE,
    CostType.EXECUTION_PROGRAM_VOLUME_CODE,
    CostType.EXECUTION_PROGRAM_VOLUME_RUNTIME,
    CostType.EXECUTION_PROGRAM_VOLUME_DATA,
    CostType.EXECUTION_VOLUME_INMUTABLE,
]


def get_message_costs_with_file_sizes(
    session: DbSession, item_hash: str
) -> List[Tuple[AccountCostsDb, Optional[int]]]:
    """Return cost rows for a message with file sizes (bytes) resolved in a single query.

    Joins account_costs → file_pins → files for the types listed in
    ``_DB_SIZED_COST_TYPES``.  For all other types (EXECUTION, PERSISTENT,
    ROOTFS, DISCOUNT) ``file_size`` is ``None``; callers should fall back to
    the message content for ROOTFS and PERSISTENT.
    """
    stmt = (
        select(
            AccountCostsDb,
            StoredFileDb.size.label("file_size"),
        )
        .outerjoin(
            FilePinDb,
            and_(
                FilePinDb.item_hash == AccountCostsDb.ref,
                FilePinDb.type == FilePinType.MESSAGE.value,
                AccountCostsDb.type.in_(_DB_SIZED_COST_TYPES),
            ),
        )
        .outerjoin(StoredFileDb, StoredFileDb.hash == FilePinDb.file_hash)
        .where(AccountCostsDb.item_hash == item_hash)
    )
    return [(row.AccountCostsDb, row.file_size) for row in session.execute(stmt).all()]


def make_costs_upsert_query(costs: List[AccountCostsDb]) -> Insert:
    costs_dict = [
        cost.to_dict(
            exclude={
                "id",
            }
        )
        for cost in costs
    ]

    upsert_stmt = insert(AccountCostsDb).values(costs_dict)

    return upsert_stmt.on_conflict_do_update(
        constraint="account_costs_owner_item_hash_type_name_key",
        set_={
            "cost_hold": upsert_stmt.excluded.cost_hold,
            "cost_stream": upsert_stmt.excluded.cost_stream,
            "cost_credit": upsert_stmt.excluded.cost_credit,
        },
    )


def delete_costs_for_message(session: DbSession, item_hash: str) -> None:
    delete_stmt = delete(AccountCostsDb).where(AccountCostsDb.item_hash == item_hash)
    session.execute(delete_stmt)


def delete_costs_for_forgotten_and_deleted_messages(session: DbSession) -> None:
    delete_stmt = (
        delete(AccountCostsDb)
        .where(AccountCostsDb.item_hash == MessageStatusDb.item_hash)
        .where(
            (MessageStatusDb.status == MessageStatus.FORGOTTEN)
            | (MessageStatusDb.status == MessageStatus.REMOVED)
        )
        .execution_options(synchronize_session=False)
    )
    session.execute(delete_stmt)


def get_costs_summary(
    session: DbSession,
    address: Optional[str] = None,
    item_hash: Optional[str] = None,
    payment_type: Optional[PaymentType] = None,
) -> dict:
    """
    Get aggregated cost summary with optional filtering.

    Args:
        session: Database session
        address: Optional filter by owner address
        item_hash: Optional filter by specific resource
        payment_type: Optional filter by payment type (hold, superfluid, credit)

    Returns:
        Dictionary with total_cost_hold, total_cost_stream, total_cost_credit, resource_count
    """
    select_stmt = select(
        func.sum(AccountCostsDb.cost_hold).label("total_cost_hold"),
        func.sum(AccountCostsDb.cost_stream).label("total_cost_stream"),
        func.sum(AccountCostsDb.cost_credit).label("total_cost_credit"),
        func.count(func.distinct(AccountCostsDb.item_hash)).label("resource_count"),
    ).select_from(AccountCostsDb)

    if address:
        select_stmt = select_stmt.where(AccountCostsDb.owner == address)
    if item_hash:
        select_stmt = select_stmt.where(AccountCostsDb.item_hash == item_hash)
    if payment_type:
        select_stmt = select_stmt.where(AccountCostsDb.payment_type == payment_type)

    result = session.execute(select_stmt).one()

    return {
        "total_cost_hold": format_cost_str(Decimal(result.total_cost_hold or 0)),
        "total_cost_stream": format_cost_str(Decimal(result.total_cost_stream or 0)),
        "total_cost_credit": format_cost_str(Decimal(result.total_cost_credit or 0)),
        "resource_count": result.resource_count or 0,
    }


def get_resources_with_costs(
    session: DbSession,
    address: Optional[str] = None,
    item_hash: Optional[str] = None,
    payment_type: Optional[PaymentType] = None,
    page: int = 1,
    pagination: int = 100,
) -> list:
    """
    Get list of resources with their aggregated costs.

    Returns a list of resources with item_hash, owner, payment_type,
    and aggregated costs (cost_hold, cost_stream, cost_credit).
    """
    select_stmt = (
        select(
            AccountCostsDb.item_hash,
            AccountCostsDb.owner,
            AccountCostsDb.payment_type,
            func.sum(AccountCostsDb.cost_hold).label("cost_hold"),
            func.sum(AccountCostsDb.cost_stream).label("cost_stream"),
            func.sum(AccountCostsDb.cost_credit).label("cost_credit"),
        )
        .select_from(AccountCostsDb)
        .group_by(
            AccountCostsDb.item_hash,
            AccountCostsDb.owner,
            AccountCostsDb.payment_type,
        )
        .order_by(AccountCostsDb.item_hash)
    )

    if address:
        select_stmt = select_stmt.where(AccountCostsDb.owner == address)
    if item_hash:
        select_stmt = select_stmt.where(AccountCostsDb.item_hash == item_hash)
    if payment_type:
        select_stmt = select_stmt.where(AccountCostsDb.payment_type == payment_type)

    select_stmt = select_stmt.offset((page - 1) * pagination)
    if pagination:
        select_stmt = select_stmt.limit(pagination)

    return list(session.execute(select_stmt).all())


def count_resources_with_costs(
    session: DbSession,
    address: Optional[str] = None,
    item_hash: Optional[str] = None,
    payment_type: Optional[PaymentType] = None,
) -> int:
    """
    Count distinct resources matching the given filters.
    """
    select_stmt = select(
        func.count(func.distinct(AccountCostsDb.item_hash))
    ).select_from(AccountCostsDb)

    if address:
        select_stmt = select_stmt.where(AccountCostsDb.owner == address)
    if item_hash:
        select_stmt = select_stmt.where(AccountCostsDb.item_hash == item_hash)
    if payment_type:
        select_stmt = select_stmt.where(AccountCostsDb.payment_type == payment_type)

    return session.execute(select_stmt).scalar() or 0
