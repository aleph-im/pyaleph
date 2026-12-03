import asyncio
import datetime as dt
import importlib.resources
import json
import logging
from typing import (
    Any,
    AsyncIterator,
    Dict,
    List,
    Optional,
    Self,
    Tuple,
    TypedDict,
    Union,
)

from aleph_message.models import Chain
from configmanager import Config
from eth_account import Account
from eth_typing import URI, ABIEvent, Address, BlockNumber, ChecksumAddress
from hexbytes import HexBytes
from web3 import AsyncHTTPProvider, AsyncWeb3
from web3._utils.events import get_event_data
from web3.contract import AsyncContract
from web3.exceptions import MismatchedABI, Web3RPCError
from web3.gas_strategies.rpc import rpc_gas_price_strategy
from web3.middleware import LocalFilterMiddleware
from web3.types import ENS, LogReceipt, Nonce, TxParams

from aleph.db.accessors.chains import get_last_height, upsert_chain_sync_status
from aleph.db.accessors.messages import get_unconfirmed_messages
from aleph.db.accessors.pending_messages import count_pending_messages
from aleph.db.accessors.pending_txs import count_pending_txs
from aleph.db.models.chains import ChainTxDb
from aleph.exceptions import AlephStorageException
from aleph.schemas.chains.tx_context import TxContext
from aleph.toolkit.timestamp import utc_now
from aleph.types.chain_sync import ChainEventType
from aleph.types.db_session import DbSessionFactory

from .abc import ChainWriter
from .chain_data_service import ChainDataService, PendingTxPublisher
from .evm import EVMVerifier
from .indexer_reader import AlephIndexerReader

LOGGER = logging.getLogger("chains.ethereum")
LOGGER.setLevel(logging.INFO)
CHAIN_NAME = "ETH"
MAX_ANCHOR_BATCHES = 1_000

# JSON-RPC error codes indicating that a getLogs request exceeds the
# provider's block range limit. Infura used to return -32005 but now
# returns -32602, and may return -32600 on some endpoints/networks.
BLOCK_RANGE_LIMIT_ERROR_CODES = frozenset({-32005, -32602, -32600})


class GetLogsException(Exception): ...


class TooManyLogsInRange(GetLogsException):
    start_block: BlockNumber
    end_block: BlockNumber


class FeeEstimate(TypedDict, total=False):
    maxFeePerGas: int
    maxPriorityFeePerGas: int
    gasPrice: int


def make_web3_client(rpc_url: URI, chain_id: int, timeout: int) -> AsyncWeb3:
    web3 = AsyncWeb3(
        AsyncHTTPProvider(
            rpc_url,
            request_kwargs={"timeout": timeout},
        )
    )
    web3.middleware_onion.add(LocalFilterMiddleware)
    web3.eth.set_gas_price_strategy(rpc_gas_price_strategy)

    return web3


async def _get_contract_abi() -> Any:
    contract_abi_resource = (
        importlib.resources.files("aleph.chains.assets") / "ethereum_sc_abi.json"
    )
    with contract_abi_resource.open("r", encoding="utf-8") as f:
        return json.load(f)


async def get_contract(
    web3_client: AsyncWeb3, contract_address: Union[Address, ChecksumAddress, ENS]
) -> AsyncContract:
    return web3_client.eth.contract(
        address=contract_address, abi=await _get_contract_abi()
    )


class EthereumVerifier(EVMVerifier):
    pass


class EthereumConnector(ChainWriter):
    def __init__(
        self,
        web3_client: AsyncWeb3,
        contract: AsyncContract,
        authorized_emitters: List[Address],
        max_gas_price: int,
        start_height: BlockNumber,
        max_block_range: int,
        session_factory: DbSessionFactory,
        pending_tx_publisher: PendingTxPublisher,
        chain_data_service: ChainDataService,
    ):
        self.web3_client = web3_client
        self.contract = contract
        self.authorized_emitters = authorized_emitters
        self.max_gas_price = max_gas_price
        self.start_height = start_height
        self.max_block_range = max_block_range
        self.session_factory = session_factory
        self.pending_tx_publisher = pending_tx_publisher
        self.chain_data_service = chain_data_service

        self.indexer_reader = AlephIndexerReader(
            chain=Chain.ETH,
            session_factory=session_factory,
            pending_tx_publisher=pending_tx_publisher,
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        # Closes the aiohttp ClientSession cached by AsyncHTTPProvider.
        await self.web3_client.provider.disconnect()

    @classmethod
    async def new(
        cls,
        config: Config,
        session_factory: DbSessionFactory,
        pending_tx_publisher: PendingTxPublisher,
        chain_data_service: ChainDataService,
    ) -> Self:
        web3_client = make_web3_client(
            rpc_url=config.ethereum.api_url.value,
            chain_id=config.ethereum.chain_id.value,
            timeout=config.ethereum.client_timeout.value,
        )
        contract = await get_contract(web3_client, config.ethereum.sync_contract.value)
        return cls(
            web3_client=web3_client,
            contract=contract,
            authorized_emitters=config.ethereum.authorized_emitters.value,
            max_gas_price=config.ethereum.max_gas_price.value,
            start_height=BlockNumber(config.ethereum.start_height.value),
            max_block_range=config.ethereum.max_block_range.value,
            session_factory=session_factory,
            pending_tx_publisher=pending_tx_publisher,
            chain_data_service=chain_data_service,
        )

    async def get_last_height(self, sync_type: ChainEventType) -> BlockNumber:
        """Returns the last height for which we already have the ethereum data."""
        with self.session_factory() as session:
            last_synced_height = get_last_height(
                session=session, chain=Chain.ETH, sync_type=sync_type
            )

        if last_synced_height is None:
            return self.start_height

        return BlockNumber(last_synced_height)

    async def _get_logs_in_block_range(
        self,
        start_block: BlockNumber,
        end_block: BlockNumber,
    ) -> List[LogReceipt]:
        """
        Retrieves logs from the Aleph message sync contract and handles RPC-specific exceptions.
        """

        LOGGER.info(f"Fetching logs in range {start_block}..{end_block}")
        try:
            logs = await self.web3_client.eth.get_logs(
                {
                    "address": self.contract.address,
                    "fromBlock": start_block,
                    "toBlock": end_block,
                }
            )
            return logs
        except Web3RPCError as e:
            # Handle limit exceptions
            if rpc_response := e.rpc_response:
                if rpc_response["error"]["code"] in BLOCK_RANGE_LIMIT_ERROR_CODES:
                    raise TooManyLogsInRange(start_block, end_block) from e

            # Unexpected issue, pass the exception to the caller
            raise

    async def _get_all_logs_in_batches(
        self, start_block: BlockNumber, max_block_range: int
    ) -> AsyncIterator[LogReceipt]:
        block_range = max_block_range

        while True:
            last_eth_block = await self.web3_client.eth.block_number
            # Already synced to the chain tip, nothing to fetch. Some RPC
            # providers reject requests where fromBlock > toBlock.
            if start_block > last_eth_block:
                return
            # Note: the range in get_logs is [start, end].
            end_block = min(last_eth_block, BlockNumber(start_block + block_range - 1))

            try:
                for log in await self._get_logs_in_block_range(start_block, end_block):
                    yield log

                start_block = BlockNumber(end_block + 1)
                # On success, reset the range size.
                block_range = self.max_block_range
            except TooManyLogsInRange:
                block_range //= 2
                if block_range < 1:
                    raise GetLogsException(
                        f"Cannot fetch logs: block range reduced to zero at block {start_block}"
                    )
                LOGGER.info(
                    f"Too many logs in range {start_block}..{end_block}, reducing to {block_range} blocks"
                )

            if end_block == last_eth_block:
                break

    async def _get_logs(self, start_block: BlockNumber) -> AsyncIterator[LogReceipt]:
        # Always fetch in batches of at most `max_block_range` blocks. Fetching
        # everything in one request is not an option as RPC providers signal
        # oversized requests in provider-specific ways we cannot all detect.
        async for log in self._get_all_logs_in_batches(
            start_block=start_block, max_block_range=self.max_block_range
        ):
            yield log

    async def _request_transactions(
        self, abi: ABIEvent, start_block: BlockNumber
    ) -> AsyncIterator[Tuple[Dict, TxContext]]:
        """Continuously request data from the Ethereum blockchain.
        TODO: support websocket API.
        """

        async for log in self._get_logs(start_block=start_block):
            try:
                event_data = get_event_data(self.web3_client.codec, abi, log)
            except MismatchedABI:
                # Ignore message events, they're handled by the indexer reader.
                continue
            LOGGER.info("Handling TX in block %s" % event_data.blockNumber)
            publisher = event_data.args.addr
            timestamp = event_data.args.timestamp

            if publisher in self.authorized_emitters:
                message = event_data.args.message
                try:
                    jdata = json.loads(message)
                    context = TxContext(
                        chain=Chain(CHAIN_NAME),
                        hash=event_data.transactionHash.hex(),
                        time=timestamp,
                        height=event_data.blockNumber,
                        publisher=publisher,
                    )
                    yield jdata, context

                except json.JSONDecodeError:
                    # if it's not valid json, just ignore it...
                    LOGGER.info(
                        "Incoming logic data is not JSON, ignoring. %r" % message
                    )

                except Exception:
                    LOGGER.exception("Can't decode incoming logic data %r" % message)

            else:
                LOGGER.info(
                    "TX with unauthorized emitter %s in block %s",
                    publisher,
                    event_data.blockNumber,
                )

            # Since we got no critical exception, save last received object
            # block height to do next requests from there.
            last_height = event_data.blockNumber
            if last_height:
                with self.session_factory() as session:
                    upsert_chain_sync_status(
                        session=session,
                        chain=Chain.ETH,
                        sync_type=ChainEventType.SYNC,
                        height=last_height,
                        update_datetime=utc_now(),
                    )
                    session.commit()

    async def fetch_ethereum_sync_events(self):
        last_synced_height = await self.get_last_height(sync_type=ChainEventType.SYNC)
        LOGGER.info("Last synced block is #%d" % last_synced_height)

        abi = self.contract.events.SyncEvent._get_event_abi()

        async for jdata, context in self._request_transactions(
            abi=abi, start_block=BlockNumber(last_synced_height + 1)
        ):
            tx = ChainTxDb.from_sync_tx_context(tx_context=context, tx_data=jdata)
            with self.session_factory() as session:
                await self.pending_tx_publisher.add_and_publish_pending_tx(
                    session=session, tx=tx
                )
                session.commit()

    async def fetch_sync_events_task(self, poll_interval: int):
        while True:
            try:
                await self.fetch_ethereum_sync_events()
            except Exception:
                LOGGER.exception(
                    "An unexpected exception occurred, "
                    f"relaunching Ethereum message sync in {poll_interval} seconds"
                )
            else:
                LOGGER.info(
                    f"Processed all transactions, waiting {poll_interval} seconds."
                )

            await asyncio.sleep(poll_interval)

    async def fetcher(self, config: Config):
        message_event_task = self.indexer_reader.fetcher(
            indexer_url=config.aleph.indexer_url.value,
            # The indexer requires the address to be in the same format as the address it was
            # configured with. This appears to be lowercase for now.
            smart_contract_address=config.ethereum.sync_contract.value.lower(),
            event_type=ChainEventType.MESSAGE,
        )
        sync_event_task = self.fetch_sync_events_task(
            poll_interval=config.ethereum.message_delay.value
        )

        await asyncio.gather(message_event_task, sync_event_task)

    async def _get_fee_estimates(self) -> FeeEstimate:
        """
        Estimate gas fees for the next transaction.

        Uses EIP-1559 when fee history is available, with a legacy gas price
        fallback otherwise. We aim for cheap "slow" inclusion (we are fine
        waiting for a cheaper slot) by deriving the priority fee from the 25th
        percentile of recent blocks. The estimate is intentionally left
        uncapped here: the caller rejects estimates above the configured target
        so the packer retries later instead of overpaying.
        """
        # 25th-percentile priority fee over the last 5 blocks, for a conservative
        # (slow) tip. Skip empty blocks whose reward list is missing.
        fee_history = await self.web3_client.eth.fee_history(5, "latest", [25])
        base_fee_per_gas = fee_history["baseFeePerGas"][-1]
        priority_fees = [reward[0] for reward in fee_history["reward"] if reward]

        if not priority_fees:
            # No usable priority data (e.g. only empty blocks): fall back to the
            # node's legacy gas price with the historical 10% buffer.
            gas_price = int(await self.web3_client.eth.gas_price * 1.1)
            return FeeEstimate(gasPrice=gas_price)

        max_priority_fee_per_gas = sum(priority_fees) // len(priority_fees)
        # maxFeePerGas is only an upper bound; 2x the base fee leaves headroom
        # for base-fee growth while the transaction waits to be included.
        max_fee_per_gas = (base_fee_per_gas * 2) + max_priority_fee_per_gas

        return FeeEstimate(
            maxFeePerGas=max_fee_per_gas,
            maxPriorityFeePerGas=max_priority_fee_per_gas,
        )

    async def _broadcast_content(
        self, account, fee_estimate: FeeEstimate, nonce: Nonce, content: str
    ):
        # Type hints require a fully typed TxParams, but reality works with a
        # minimal dict.
        tx_params: TxParams = {
            "chainId": await self.web3_client.eth.chain_id,
            "nonce": nonce,
            "from": account.address,
            **fee_estimate,  # type: ignore[typeddict-item]
        }
        tx = await self.contract.functions.doEmit(content).build_transaction(tx_params)

        if "maxFeePerGas" in fee_estimate:
            # web3 7.15.0's async_fill_transaction_defaults inserts a `gasPrice`
            # key even on an EIP-1559 (type 2) transaction, populated with the
            # unawaited eth.gas_price coroutine object (RuntimeWarning: coroutine
            # 'AsyncEth.gas_price' was never awaited). eth_account then rejects
            # the typed transaction with:
            #   TypeError: Transaction had invalid fields: {'gasPrice': <coroutine ...>}
            # Strip the bogus field before signing.
            tx.pop("gasPrice", None)

        signed_tx = account.sign_transaction(tx)
        return await self.web3_client.eth.send_raw_transaction(
            signed_tx.raw_transaction
        )

    async def broadcast_messages(
        self,
        account,
        messages,
        nonce: Nonce,
    ) -> HexBytes:
        # Type hints are wrong on this method, for some reason it's typed as sync - ignore until fixed
        fee_estimate = await self._get_fee_estimates()

        # Reject (and let the packer retry later) if even our fee ceiling is
        # above the configured target, so we wait for a cheaper slot instead of
        # overpaying.
        max_fee = fee_estimate.get("maxFeePerGas") or fee_estimate.get("gasPrice")
        if max_fee and max_fee > self.max_gas_price:
            raise AlephStorageException(
                f"Gas price too high: {max_fee} > {self.max_gas_price}"
            )

        with self.session_factory() as session:
            sync_event_payload = (
                await self.chain_data_service.prepare_sync_event_payload(
                    session=session, messages=messages
                )
            )
            session.commit()

        return await self._broadcast_content(
            account,
            fee_estimate,
            nonce,
            sync_event_payload.json(),
        )

    async def _anchor_unconfirmed_messages(
        self,
        config: Config,
        account,
        nonce: Nonce,
    ) -> int:
        batch_size = config.aleph.jobs.max_unconfirmed_messages.value
        if batch_size <= 0:
            raise ValueError(
                "aleph.jobs.max_unconfirmed_messages must be greater than 0"
            )

        after: Optional[Tuple[dt.datetime, str]] = None
        anchored = 0

        for _batch_index in range(MAX_ANCHOR_BATCHES):
            with self.session_factory() as session:
                messages = list(
                    get_unconfirmed_messages(
                        session=session,
                        limit=batch_size,
                        after=after,
                    )
                )

            if not messages:
                break

            LOGGER.info("Chain sync: %d unconfirmed messages", len(messages))
            try:
                response = await self.broadcast_messages(
                    account=account,
                    messages=messages,
                    nonce=nonce,
                )
            except Exception:
                LOGGER.exception("Error while broadcasting messages to Ethereum")
                break

            LOGGER.info("Broadcast %r on %s" % (response, Chain.ETH.value))

            anchored += len(messages)
            last_message = messages[-1]
            after = (last_message.reception_time, last_message.item_hash)
            nonce = Nonce(nonce + 1)
        else:
            LOGGER.warning(
                "Stopped anchoring after %d batches; remaining messages will be "
                "retried on the next cycle",
                MAX_ANCHOR_BATCHES,
            )

        return anchored

    async def packer(self, config: Config):
        pri_key = HexBytes(config.ethereum.private_key.value)
        account = Account.from_key(pri_key)
        address = account.address

        LOGGER.info("Ethereum Connector set up with address %s" % address)
        i = 0
        while True:
            with self.session_factory() as session:
                # Wait for sync operations to complete
                if (count_pending_txs(session=session, chain=Chain.ETH)) or (
                    count_pending_messages(session=session, chain=Chain.ETH)
                ) > 1000:
                    await asyncio.sleep(30)
                    continue

                if i >= 100:
                    await asyncio.sleep(30)  # wait three (!!) blocks
                    i = 0

                # Include pending transactions: a drain may queue several
                # anchor transactions before the next cycle starts.
                nonce = await self.web3_client.eth.get_transaction_count(
                    account.address, "pending"
                )

            try:
                anchored = await self._anchor_unconfirmed_messages(
                    config=config,
                    account=account,
                    nonce=nonce,
                )
                if anchored:
                    LOGGER.info(
                        "Anchored %d unconfirmed messages on %s",
                        anchored,
                        Chain.ETH.value,
                    )
            except Exception:
                LOGGER.exception("Error while broadcasting messages to Ethereum")

            await asyncio.sleep(config.ethereum.commit_delay.value)
            i += 1
