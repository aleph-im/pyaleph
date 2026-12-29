import datetime as dt
import logging
from typing import Any, Dict, List, Mapping, Optional

import aio_pika.abc
import psycopg2
import sqlalchemy.exc
from aleph_message.models import ItemHash, ItemType, MessageType
from configmanager import Config
from pydantic import ValidationError
from sqlalchemy.dialects.postgresql import insert

from aleph.chains.signature_verifier import SignatureVerifier
from aleph.db.accessors.chains import get_tx_height
from aleph.db.accessors.cost import make_costs_upsert_query
from aleph.db.accessors.files import insert_content_file_pin, upsert_file
from aleph.db.accessors.messages import (
    get_forgotten_message,
    get_message_by_item_hash,
    get_message_status,
    make_confirmation_upsert_query,
    make_message_status_upsert_query,
    make_message_upsert_query,
    reject_new_pending_message,
)
from aleph.db.accessors.pending_messages import delete_pending_message
from aleph.db.models import MessageDb, MessageStatusDb, PendingMessageDb
from aleph.db.models.account_costs import AccountCostsDb
from aleph.db.models.messages import ForgottenMessageDb
from aleph.exceptions import ContentCurrentlyUnavailable, InvalidContent
from aleph.handlers.content.aggregate import AggregateMessageHandler
from aleph.handlers.content.content_handler import ContentHandler
from aleph.handlers.content.forget import ForgetMessageHandler
from aleph.handlers.content.post import PostMessageHandler
from aleph.handlers.content.store import StoreMessageHandler
from aleph.handlers.content.vm import VmMessageHandler
from aleph.handlers.content.vprogram import VProgramMessageHandler
from aleph.schemas.pending_messages import parse_message
from aleph.storage import StorageService
from aleph.toolkit.blocklist import first_blocked_address
from aleph.toolkit.timestamp import timestamp_to_datetime
from aleph.types.db_session import DbSession, DbSessionFactory
from aleph.types.files import FileType
from aleph.types.message_processing_result import ProcessedMessage, RejectedMessage
from aleph.types.message_status import (
    BlockedSender,
    ErrorCode,
    InvalidMessageException,
    InvalidMessageFormat,
    InvalidSignature,
    MessageContentUnavailable,
    MessageOrigin,
    MessageStatus,
)

LOGGER = logging.getLogger(__name__)

BLOCKED_SENDER_LOG_INTERVAL = dt.timedelta(minutes=1)


def get_tx_height_from_pending_message(
    session: DbSession, pending_message: PendingMessageDb
) -> Optional[int]:
    """Resolve the on-chain height that published this pending message, if any.

    Messages replayed from chain data (sync from scratch, node catching up on
    history) arrive with a ``tx_hash`` whose block height proves the message
    was published long before it is processed. Cost cut-off checks rely on
    this evidence: a fresh node must not re-charge (and reject as
    insufficiently funded) a message that was confirmed on-chain years ago.
    """
    if pending_message.tx_hash is None:
        return None

    return get_tx_height(session, pending_message.tx_hash)


class BaseMessageHandler:
    content_handlers: Dict[MessageType, ContentHandler]

    def __init__(
        self,
        storage_service: StorageService,
        config: Config,
    ):
        self.storage_service = storage_service
        self.config = config

        vm_handler = VmMessageHandler()

        self.content_handlers = {
            MessageType.aggregate: AggregateMessageHandler(),
            MessageType.instance: vm_handler,
            MessageType.post: PostMessageHandler(
                balances_addresses=config.aleph.balances.addresses.value,
                balances_post_type=config.aleph.balances.post_type.value,
                credit_balances_addresses=config.aleph.credit_balances.addresses.value,
                credit_balances_post_types=config.aleph.credit_balances.post_types.value,
                credit_balances_channels=config.aleph.credit_balances.channels.value,
                scoring_addresses=config.aleph.scoring.addresses.value,
                scoring_channel=config.aleph.scoring.channel.value,
                scoring_metrics_post_type=config.aleph.scoring.metrics_post_type.value,
                config=config,
            ),
            MessageType.program: vm_handler,
            MessageType.store: StoreMessageHandler(
                storage_service=storage_service,
                grace_period=config.storage.grace_period.value,
                max_unauthenticated_upload_file_size=config.storage.max_unauthenticated_upload_file_size.value,
            ),
            MessageType.v_program: VProgramMessageHandler(
                storage_service=storage_service
            ),
        }

        self.content_handlers[MessageType.forget] = ForgetMessageHandler(
            content_handlers=self.content_handlers,
        )

    # TODO typing: make this function generic on message type
    def get_content_handler(self, message_type: MessageType) -> ContentHandler:
        return self.content_handlers[message_type]

    async def fetch_pending_message(
        self, pending_message: PendingMessageDb
    ) -> MessageDb:
        item_hash = pending_message.item_hash

        try:
            content = await self.storage_service.get_message_content(pending_message)
        except InvalidContent as e:
            error_msg = f"Invalid message content for {item_hash}: {str(e)}"
            LOGGER.warning(error_msg)
            raise InvalidMessageFormat(error_msg)

        except (ContentCurrentlyUnavailable, Exception) as e:
            if not isinstance(e, ContentCurrentlyUnavailable):
                LOGGER.exception("Can't get content of object %s" % item_hash)
            raise MessageContentUnavailable(
                item_hash, "could not fetch message content"
            )

        try:
            validated_message = MessageDb.from_pending_message(
                pending_message=pending_message,
                content_dict=content.value,
                content_size=len(content.raw_value),
                reception_time=pending_message.reception_time,
            )
        except ValidationError as e:
            raise InvalidMessageFormat(errors=e.errors()) from e

        return validated_message

    async def load_fetched_content(
        self, session: DbSession, pending_message: PendingMessageDb
    ) -> PendingMessageDb:
        if pending_message.item_type != ItemType.inline:
            pending_message.fetched = False
            return pending_message

        # We reuse fetch_pending_messages to load the inline content. The check
        # above ensures we will not load content from the network here.
        message = await self.fetch_pending_message(pending_message=pending_message)
        content_handler = self.get_content_handler(message.type)
        is_fetched = await content_handler.is_related_content_fetched(
            session=session, message=message
        )

        pending_message.fetched = is_fetched
        pending_message.content = message.content
        return pending_message


class MessagePublisher(BaseMessageHandler):
    """
    Class in charge of adding pending messages to the node.
    """

    def __init__(
        self,
        session_factory: DbSessionFactory,
        storage_service: StorageService,
        config: Config,
        pending_message_exchange: aio_pika.abc.AbstractExchange,
    ):
        super().__init__(
            storage_service=storage_service,
            config=config,
        )
        self.session_factory = session_factory
        self.pending_message_exchange = pending_message_exchange
        self._blocked_sender_log_at: Dict[str, dt.datetime] = {}

    def _log_blocked_sender(self, item_hash: str, blocked_address: str) -> None:
        now = dt.datetime.now(dt.timezone.utc)
        last_log_at = self._blocked_sender_log_at.get(blocked_address)
        if last_log_at is None or now - last_log_at >= BLOCKED_SENDER_LOG_INTERVAL:
            LOGGER.warning(
                "Dropping message %s involving blocked account %s",
                item_hash,
                blocked_address,
            )
            self._blocked_sender_log_at[blocked_address] = now

    async def _publish_pending_message(self, pending_message: PendingMessageDb) -> None:
        mq_message = aio_pika.Message(body=f"{pending_message.id}".encode("utf-8"))
        process_or_fetch = "process" if pending_message.fetched else "fetch"
        if pending_message.origin != MessageOrigin.ONCHAIN:
            await self.pending_message_exchange.publish(
                mq_message,
                routing_key=f"{process_or_fetch}.{pending_message.item_hash}",
            )

    async def add_pending_message(
        self,
        message_dict: Mapping[str, Any],
        reception_time: dt.datetime,
        tx_hash: Optional[str] = None,
        check_message: bool = True,
        origin: Optional[MessageOrigin] = MessageOrigin.P2P,
    ) -> Optional[PendingMessageDb]:
        # TODO: this implementation is just messy, improve it.
        with self.session_factory() as session:
            try:
                # we don't check signatures yet.
                message = parse_message(message_dict)

                owner = getattr(message.content, "address", None)
                blocked_address = (
                    first_blocked_address(
                        sender=message.sender,
                        owner=owner,
                        blocked_addresses=self.config.aleph.blocked_senders.value,
                    )
                    if origin != MessageOrigin.ONCHAIN
                    else None
                )
                if blocked_address is not None:
                    self._log_blocked_sender(message.item_hash, blocked_address)
                    return None
            except InvalidMessageException as e:
                LOGGER.warning(e)
                reject_new_pending_message(
                    session=session,
                    pending_message=message_dict,
                    exception=e,
                    tx_hash=tx_hash,
                )
                session.commit()
                return None

            if check_message and not message.signature:
                error = InvalidSignature("Missing signature")
                LOGGER.warning(
                    "Rejecting message %s: missing signature", message.item_hash
                )
                reject_new_pending_message(
                    session=session,
                    pending_message=message_dict,
                    exception=error,
                    tx_hash=tx_hash,
                )
                session.commit()
                return None

            pending_message = PendingMessageDb.from_obj(
                message,
                reception_time=reception_time,
                tx_hash=tx_hash,
                check_message=check_message,
                origin=origin,
            )

            try:
                pending_message = await self.load_fetched_content(
                    session, pending_message
                )
            except InvalidMessageException as e:
                LOGGER.warning("Invalid message: %s - %s", message.item_hash, str(e))
                reject_new_pending_message(
                    session=session,
                    pending_message=message_dict,
                    exception=e,
                    tx_hash=tx_hash,
                )
                session.commit()
                return None

            # Check message status - only proceed if REJECTED (retry) or no status (new)
            # PENDING = already in queue, PROCESSED/FORGOTTEN/etc = already handled
            message_status = get_message_status(
                session, ItemHash(pending_message.item_hash)
            )
            if message_status and message_status.status != MessageStatus.REJECTED:
                if (
                    message_status.status
                    in (
                        MessageStatus.PROCESSED,
                        MessageStatus.REMOVING,
                    )
                    and tx_hash
                ):
                    # Message already processed (or being removed but could go back to processed).
                    # Record the on-chain confirmation - a message can have multiple confirmations.
                    session.execute(
                        make_confirmation_upsert_query(
                            item_hash=pending_message.item_hash, tx_hash=tx_hash
                        )
                    )
                    session.commit()
                    LOGGER.debug(
                        "Message %s has status %s, added confirmation for tx %s",
                        pending_message.item_hash,
                        message_status.status.value,
                        tx_hash,
                    )
                else:
                    LOGGER.debug(
                        "Message %s has status %s, skipping",
                        pending_message.item_hash,
                        message_status.status.value,
                    )
                return None

            upsert_message_status_stmt = make_message_status_upsert_query(
                item_hash=pending_message.item_hash,
                new_status=MessageStatus.PENDING,
                reception_time=reception_time,
                where=MessageStatusDb.status == MessageStatus.REJECTED,
            )
            insert_pending_message_stmt = (
                insert(PendingMessageDb)
                .values(pending_message.to_dict(exclude={"id"}))
                .on_conflict_do_nothing("uq_pending_message")
            )

            try:
                session.execute(upsert_message_status_stmt)
                session.execute(insert_pending_message_stmt)
                session.commit()
            except sqlalchemy.exc.IntegrityError:
                # Handle the unique constraint violation.
                LOGGER.warning("Duplicate pending message detected trying to save it.")
                return None

            except (psycopg2.Error, sqlalchemy.exc.SQLAlchemyError) as e:
                LOGGER.warning(
                    "Failed to add new pending message %s - DB error: %s",
                    pending_message.item_hash,
                    str(e),
                )
                session.rollback()
                reject_new_pending_message(
                    session=session,
                    pending_message=message_dict,
                    exception=e,
                    tx_hash=tx_hash,
                )
                session.commit()
                return None

            await self._publish_pending_message(pending_message)
            return pending_message


class MessageHandler(BaseMessageHandler):
    """
    Class in charge of processing pending messages, i.e. validate their correctness, fetch related
    content and insert data in the proper DB tables.
    """

    content_handlers: Dict[MessageType, ContentHandler]

    def __init__(
        self,
        signature_verifier: SignatureVerifier,
        storage_service: StorageService,
        config: Config,
    ):
        super().__init__(storage_service=storage_service, config=config)
        self._signature_verifier = signature_verifier

    def _validate_not_blocked(
        self,
        pending_message: PendingMessageDb,
        owner: Optional[str] = None,
    ) -> None:
        if pending_message.origin == MessageOrigin.ONCHAIN:
            return

        blocked_address = first_blocked_address(
            sender=pending_message.sender,
            owner=owner,
            blocked_addresses=self.config.aleph.blocked_senders.value,
        )
        if blocked_address is not None:
            LOGGER.warning(
                "Rejecting message %s involving blocked account %s",
                pending_message.item_hash,
                blocked_address,
            )
            raise BlockedSender(
                f"Message {pending_message.item_hash} involves blocked account "
                f"{blocked_address}"
            )

    async def verify_signature(self, pending_message: PendingMessageDb) -> None:
        if pending_message.check_message:
            await self._signature_verifier.verify_signature(pending_message)

    @staticmethod
    async def confirm_existing_message(
        session: DbSession,
        existing_message: MessageDb,
        pending_message: PendingMessageDb,
    ):
        if pending_message.signature != existing_message.signature:
            raise InvalidSignature(f"Invalid signature for {pending_message.item_hash}")

        delete_pending_message(session=session, pending_message=pending_message)
        if tx_hash := pending_message.tx_hash:
            session.execute(
                make_confirmation_upsert_query(
                    item_hash=pending_message.item_hash, tx_hash=tx_hash
                )
            )

    @staticmethod
    async def confirm_existing_forgotten_message(
        session: DbSession,
        forgotten_message: ForgottenMessageDb,
        pending_message: PendingMessageDb,
    ):
        if pending_message.signature != forgotten_message.signature:
            raise InvalidSignature(f"Invalid signature for {pending_message.item_hash}")

        delete_pending_message(session=session, pending_message=pending_message)

    async def insert_message(
        self, session: DbSession, pending_message: PendingMessageDb, message: MessageDb
    ):
        session.execute(make_message_upsert_query(message))
        if message.item_type != ItemType.inline:
            content = message.content
            if not isinstance(content, dict):
                raise ValueError(
                    f"Non-inline message {message.item_hash} has no content dict"
                )
            upsert_file(
                session=session,
                file_hash=message.item_hash,
                size=message.size,
                file_type=FileType.FILE,
            )
            insert_content_file_pin(
                session=session,
                file_hash=message.item_hash,
                owner=message.sender,
                item_hash=message.item_hash,
                created=timestamp_to_datetime(content["time"]),
            )

        delete_pending_message(session=session, pending_message=pending_message)
        session.execute(
            make_message_status_upsert_query(
                item_hash=message.item_hash,
                new_status=MessageStatus.PROCESSED,
                reception_time=pending_message.reception_time,
                where=(MessageStatusDb.status == MessageStatus.PENDING),
            )
        )

        if tx_hash := pending_message.tx_hash:
            session.execute(
                make_confirmation_upsert_query(
                    item_hash=message.item_hash, tx_hash=tx_hash
                )
            )

    async def insert_costs(
        self, session: DbSession, costs: List[AccountCostsDb], message: MessageDb
    ):
        if len(costs) > 0:
            insert_stmt = make_costs_upsert_query(costs)
            session.execute(insert_stmt)

    async def verify_and_fetch_message(
        self, session: DbSession, pending_message: PendingMessageDb
    ) -> MessageDb:
        self._validate_not_blocked(pending_message=pending_message)
        await self.verify_signature(pending_message=pending_message)
        validated_message = await self.fetch_pending_message(
            pending_message=pending_message
        )
        self._validate_not_blocked(
            pending_message=pending_message,
            owner=(
                validated_message.owner
                or getattr(validated_message.parsed_content, "address", None)
            ),
        )
        content_handler = self.get_content_handler(pending_message.type)

        # Check Permissions before the fetch
        await content_handler.check_permissions(
            session=session, message=validated_message
        )

        await content_handler.pre_check_balance(
            session=session,
            message=validated_message,
            confirmed_height=get_tx_height_from_pending_message(
                session, pending_message
            ),
        )

        # Fetch related content like the IPFS associated file
        await content_handler.fetch_related_content(
            session=session, message=validated_message
        )

        return validated_message

    async def process(
        self, session: DbSession, pending_message: PendingMessageDb
    ) -> ProcessedMessage | RejectedMessage:
        """
        Process a pending message.

        If the message is successfully processed, returns a handled message object
        representing the processed message and some additional metadata.
        Throws a MessageProcessingException if the message cannot be processed.

        :param session: DB session.
        :param pending_message: Pending message to process.
        :return: The processed message with some metadata indicating whether the message
                 is a new one or a confirmation.
        """

        self._validate_not_blocked(pending_message=pending_message)

        # Note: Check if message already exists (and confirm it)
        existing_message = get_message_by_item_hash(
            session=session, item_hash=ItemHash(pending_message.item_hash)
        )
        if existing_message:
            self._validate_not_blocked(
                pending_message=pending_message, owner=existing_message.owner
            )
            await self.confirm_existing_message(
                session=session,
                existing_message=existing_message,
                pending_message=pending_message,
            )
            return ProcessedMessage(message=existing_message, is_confirmation=True)

        # Note: Check if message is already forgotten (and confirm it)
        # this is to avoid race conditions when a confirmation arrives after the FORGET message has been preocessed
        forgotten_message = get_forgotten_message(
            session=session, item_hash=ItemHash(pending_message.item_hash)
        )
        if forgotten_message:
            self._validate_not_blocked(
                pending_message=pending_message, owner=forgotten_message.owner
            )
            await self.confirm_existing_forgotten_message(
                session=session,
                forgotten_message=forgotten_message,
                pending_message=pending_message,
            )
            return RejectedMessage(
                pending_message=pending_message,
                error_code=ErrorCode.FORGOTTEN_DUPLICATE,
            )

        # First check the message content and verify it
        message = await self.verify_and_fetch_message(
            pending_message=pending_message, session=session
        )
        content_handler = self.get_content_handler(message.type)

        await content_handler.check_dependencies(session=session, message=message)
        await content_handler.check_permissions(session=session, message=message)
        costs = await content_handler.check_balance(
            session=session,
            message=message,
            confirmed_height=get_tx_height_from_pending_message(
                session, pending_message
            ),
        )

        await self.insert_message(
            session=session, pending_message=pending_message, message=message
        )

        if costs:
            await self.insert_costs(session=session, costs=costs, message=message)

        await content_handler.process(session=session, messages=[message])

        return ProcessedMessage(
            message=message,
            origin=(
                MessageOrigin(pending_message.origin)
                if pending_message.origin
                else None
            ),
            is_confirmation=False,
        )
