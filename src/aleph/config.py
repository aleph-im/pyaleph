import logging

from configmanager import Config, Item

from aleph.toolkit.constants import (
    DEFAULT_MAX_FILE_SIZE,
    DEFAULT_MAX_UNAUTHENTICATED_UPLOAD_FILE_SIZE,
    DEFAULT_MAX_UPLOAD_CAR_SIZE,
    DEFAULT_MAX_UPLOAD_FILE_SIZE,
    DEFAULT_REMOVAL_GRACE_PERIOD_HOURS,
)


def get_defaults():
    return {
        "logging": {
            # Logging level.
            "level": logging.WARNING,
            # Max log file size for each process.
            "max_log_file_size": 50_000_000,  # 50MB
        },
        "aleph": {
            # Name of the P2P pubsub topic used to distribute pending messages across the aleph.im network.
            "queue_topic": "ALEPH-TEST",
            # URL of another Core Channel Node to compare the synchronization status.
            "reference_node_url": None,
            # Sender or owner addresses whose live messages this node rejects.
            # Both message.sender and content.address are checked; EVM addresses
            # are compared case-insensitively. API submissions get a 403,
            # incoming messages are dropped, and queued messages are revalidated
            # when processed. Blocked accounts are also skipped or rejected as
            # credit recipients. On-chain replays are still processed to keep
            # the node's history consistent.
            "blocked_senders": [],
            # URL of the aleph.im cross-chain indexer.
            "indexer_url": "https://multichain.api.aleph.cloud",
            "auth": {
                # Public key for verifying authentication tokens (compressed secp256k1 format)
                "public_key": "0209fe82e08ec3c5c3ee4904fa147a11d49c7130579066c8a452d279d539959389",
                # Maximum token age in seconds (default: 5 minutes)
                "max_token_age": 300,
            },
            "corechannel": {
                # Address of the corechannel aggregate owner.
                "address": "0xF45f6F13BF2A2Eb6Afa83FCC9e530DcF238b5D74",
                # TTL of the cached CCN peer IDs, in seconds.
                "cache_ttl": 300,
            },
            "balances": {
                # Addresses allowed to publish balance updates.
                "addresses": [
                    "0xF45f6F13BF2A2Eb6Afa83FCC9e530DcF238b5D74",
                ],
                # POST message type for balance updates.
                "post_type": "balances-update",
            },
            "credit_balances": {
                # Addresses allowed to publish credit balance updates.
                "addresses": [
                    "0x2E4454fAD1906c0Ce6e45cBFA05cE898Ac3AC1dC",
                ],
                # POST message types for credit balance updates.
                "post_types": [
                    "aleph_credit_distribution",
                    "aleph_credit_transfer",
                    "aleph_credit_expense",
                ],
                # Allowed channels for credit balance messages.
                "channels": ["ALEPH_CREDIT"],
            },
            "scoring": {
                # Addresses allowed to publish node scoring metrics.
                "addresses": [
                    "0x289670c1703551198cb16b7608fAb4946181D339",
                    "0xDBCED11DFc1b95cb6683a89e6c7beF32Facfc0F6",
                ],
                # Channel scoring messages are published on.
                "channel": "aleph-scoring",
                # POST message type that carries the node metrics payload.
                "metrics_post_type": "aleph-network-metrics",
                # Retention horizon for crn_metrics / ccn_metrics. Partitions
                # whose upper bound is older than this are detached and dropped
                # by the metrics_partition cron job.
                "retention_months": 12,
                # How many months ahead of "now" to keep partitions
                # pre-created. Guards against incoming scoring posts
                # falling into the DEFAULT catch-all partition.
                "partition_lookahead_months": 1,
            },
            "watchdog": {
                # Each pyaleph process (the main process and the job
                # subprocesses) exits with status 2 when its event loop has
                # not run for this many seconds, so the supervisor restarts
                # it. Bounds a synchronous call that never returns, such as a
                # database connect to a half-open connection. Keep it above
                # postgres.statement_timeout_ms: a synchronous query blocks
                # the loop for its whole duration. 0 disables the watchdog.
                "stall_timeout_s": 300,
            },
            "jobs": {
                "pending_messages": {
                    # Maximum number of retries for a message.
                    "max_retries": 10,
                    # Maximum number of messages/files fetched at the same time.
                    "max_concurrency": 10,
                    # Seconds to block on the MQ "new pending message" signal
                    # when the fetcher has nothing in flight. Bounds the latency
                    # for delayed retries that arrive without an MQ notification.
                    "idle_timeout": 3,
                },
                "pending_txs": {
                    # Maximum number of chain/sync events processed at the same time.
                    "max_concurrency": 20,
                },
                # Maximum number of messages included in one anchor transaction.
                # This is a batch size, not a cycle-wide cap: the packer keeps
                # sending transactions until all unconfirmed messages are anchored.
                # Must be greater than 0; the packer raises on a non-positive value.
                "max_unconfirmed_messages": 10000,
                "cron": {
                    # Interval between cron job trackers runs, expressed in hours.
                    "period": 0.5,  # 30 mins
                },
            },
            "cache": {
                "ttl": {
                    "total_aleph_messages": 120,
                    "eth_height": 600,
                    "metrics": 10,
                },
            },
        },
        "p2p": {
            # Port used for HTTP communication between nodes.
            "http_port": 4024,
            # Port used for P2P communication between nodes.
            "port": 4025,
            # Port used to communicate with the local P2P service.
            "control_port": 4030,
            # Hostname of the P2P service.
            "daemon_host": "p2p-service",
            # Hostname of the RabbitMQ service, as viewed by the Core Channel Node code.
            "mq_host": "rabbitmq",
            # Delay between connection attempts to other nodes on the network.
            "reconnect_delay": 60,
            # Only peers seen more recently than this value will be dialed. Avoids dialing dead nodes.
            "max_peer_age": 24 * 60 * 60,
            # P2P pubsub topic used for liveness checks.
            "alive_topic": "ALIVE",
            # Enabled P2P clients (HTTP and/or P2P).
            "clients": ["http"],
            # Bootstrap peers for the P2P service.
            "peers": [
                "/dns/api2.aleph.im/tcp/4025/p2p/QmZkurbY2G2hWay59yiTgQNaQxHSNzKZFt2jbnwJhQcKgV",
                "/dns/api3.aleph.im/tcp/4025/p2p/Qmb5b2ZwJm9pVWrppf3D3iMF1bXbjZhbJTwGvKEBMZNxa2",
            ],
            # Topics to listen to by default on the P2P service.
            "topics": ["ALIVE", "ALEPH-TEST"],
        },
        "storage": {
            # Where files are kept: "filesystem" (the `folder` below) or "s3"
            # (an S3-compatible bucket, see the `s3` block).
            "engine": "filesystem",
            # Folder used to store files on the node (filesystem engine).
            "folder": "/var/lib/pyaleph",
            # Whether to store files on the node.
            "store_files": True,
            # Interval between garbage collector runs, expressed in hours.
            "garbage_collector_period": 24,
            # Grace period for files, expressed in hours.
            "grace_period": 24,
            # How long a balance-driven removal stays reversible, in hours.
            # Override with STORAGE_REMOVAL_GRACE_PERIOD_HOURS.
            "removal_grace_period_hours": Item(
                default=DEFAULT_REMOVAL_GRACE_PERIOD_HOURS,
                envvar="STORAGE_REMOVAL_GRACE_PERIOD_HOURS",
            ),
            # Maximum file size for authenticated uploads, in bytes.
            "max_file_size": DEFAULT_MAX_FILE_SIZE,
            # Maximum file size for unauthenticated uploads, in bytes.
            "max_unauthenticated_upload_file_size": DEFAULT_MAX_UNAUTHENTICATED_UPLOAD_FILE_SIZE,
            # S3-compatible object storage (Garage, MinIO, AWS S3), used when
            # `engine` is "s3". Requests use path-style addressing.
            "s3": {
                # Endpoint URL, e.g. https://s3.garage.svc.
                "endpoint_url": None,
                # Region used to sign requests ("garage" for Garage).
                "region": "garage",
                # Bucket holding the files. Must exist; checked at first use.
                "bucket": None,
                # Prepended to every object key: objects are `<prefix><hash>`.
                "prefix": "",
                # Override with STORAGE_S3_ACCESS_KEY_ID.
                "access_key_id": Item(default=None, envvar="STORAGE_S3_ACCESS_KEY_ID"),
                # Override with STORAGE_S3_SECRET_ACCESS_KEY.
                "secret_access_key": Item(
                    default=None, envvar="STORAGE_S3_SECRET_ACCESS_KEY"
                ),
                # File holding the secret key (e.g. a mounted Kubernetes
                # Secret), read once at startup with trailing whitespace
                # stripped. Wins over `secret_access_key`; a missing or empty
                # file is a startup error.
                # Override with STORAGE_S3_SECRET_ACCESS_KEY_FILE.
                "secret_access_key_file": Item(
                    default=None, envvar="STORAGE_S3_SECRET_ACCESS_KEY_FILE"
                ),
                # CA bundle (PEM file) used to verify the endpoint certificate.
                # When unset, the system store (or AWS_CA_BUNDLE) applies.
                "ca_bundle": None,
            },
        },
        "nuls2": {
            # NULS2 chain ID.
            "chain_id": 1,
            # Whether to fetch transactions from NULS2.
            "enabled": False,
            # Whether to enable publishing of messages on NULS2 from this node.
            "packing_node": False,
            # NULS2 RPC node URL.
            "api_url": "https://apiserver.nuls.io/",
            # NULS2 explorer URL.
            "explorer_url": "https://nuls.world",
            # NULS2 private key. Only required if packing_node is set to true.
            # Override with NULS2_PRIVATE_KEY.
            "private_key": Item(default=None, envvar="NULS2_PRIVATE_KEY"),
            # Address of the aleph.im smart contract on NULS2.
            "sync_address": None,
            # Delay in seconds between publication attempts.
            "commit_delay": 14,
            # Remark filter for transactions.
            "remark": "ALEPH-SYNC",
        },
        "bsc": {
            # Whether to fetch transactions from the BSC chain.
            "enabled": True,
            # Address of the aleph.im smart contract on the BSC chain.
            "sync_contract": "0xdF270752C8C71D08acbae4372687DA65AECe2D5D",
        },
        "ethereum": {
            # Whether to fetch transactions from Ethereum.
            "enabled": False,
            # Ethereum RPC node URL.
            "api_url": "http://127.0.0.1:8545",
            # Whether to enable publishing of messages on Ethereum from this node.
            "packing_node": False,
            # Ethereum chain ID.
            "chain_id": 1,
            # Ethereum private key. Only required if packing_node is set to true.
            # Override with ETHEREUM_PRIVATE_KEY.
            "private_key": Item(default=None, envvar="ETHEREUM_PRIVATE_KEY"),
            # Address of the aleph.im smart contract on Ethereum.
            "sync_contract": None,
            # Ethereum block height to start from when fetching sync events.
            "start_height": 11_400_000,
            # Largest range of blocks used when synchronizing messages in batches.
            "max_block_range": 10_000,
            # Delay in seconds between publication attempts.
            "commit_delay": 35,
            # Maximum gas price accepted when publishing to Ethereum.
            "max_gas_price": 150_000_000_000,
            # Authorized publishers for sync events.
            "authorized_emitters": ["0x23eC28598DCeB2f7082Cc3a9D670592DfEd6e0dC"],
            # Delay in seconds between blockchain message checks.
            "message_delay": 30,
            # http client timeout, default 60s
            "client_timeout": 60,
        },
        "tezos": {
            # Whether to fetch transactions from Tezos.
            "enabled": True,
            # URL of the aleph.im indexer for Tezos.
            "indexer_url": "https://tezos-mainnet.api.aleph.cloud",
            # Address of the aleph.im smart contract on Tezos.
            "sync_contract": "KT1FfEoaNvooDfYrP61Ykct6L8z7w7e2pgnT",
        },
        "postgres": {
            # Hostname of the local PostgreSQL database.
            "host": "postgres",
            # Port of the local PostgreSQL database.
            "port": 5432,
            # Name of the database.
            "database": "aleph",
            # Username for the local PostgreSQL database.
            "user": "aleph",
            # Password for the local PostgreSQL database.
            # Override with POSTGRES_PASSWORD.
            "password": Item(
                default="decentralize-everything", envvar="POSTGRES_PASSWORD"
            ),
            # File holding the password (e.g. a mounted Kubernetes Secret),
            # read with trailing whitespace stripped. Wins over `password` and
            # POSTGRES_PASSWORD; a missing or empty file is a startup error.
            # Re-read for every new connection, so a rotated password is used
            # without a restart; if PostgreSQL rejects it (role not altered
            # yet), the last password that worked is tried once more.
            # Override with POSTGRES_PASSWORD_FILE.
            "password_file": Item(default=None, envvar="POSTGRES_PASSWORD_FILE"),
            # Maximum number of concurrent connections to the local PostgreSQL database.
            "pool_size": 50,
            # Check if DB connections are still alive before reusing them.
            "pool_pre_ping": True,
            # Recycle DB connections after this many seconds of inactivity.
            "pool_recycle": 3600,
            # Fail a statement that waits more than this long (ms) to acquire a
            # lock. Bounds how long a blocked query can freeze the synchronous
            # worker event loop (a lock wait took the node down for ~30 min).
            # 0 disables.
            "lock_timeout_ms": 30000,
            # Abort any single statement running longer than this (ms), so a
            # runaway query cannot wedge the loop. 0 disables. Migrations use a
            # separate engine and are unaffected.
            "statement_timeout_ms": 120000,
            # Abort a transaction left open but idle longer than this (ms),
            # reclaiming leaked "idle in transaction" sessions. 0 disables.
            "idle_in_transaction_session_timeout_ms": 300000,
            # Give up establishing a connection (TCP, TLS, auth) after this
            # many seconds. Without it, a connection through a router whose
            # backend vanished (e.g. during a failover) blocks the process
            # forever while it still looks healthy. Set in the connection
            # URL, so it overrides a PGCONNECT_TIMEOUT environment variable.
            # libpq applies it per host/address and treats 1 as 2 (2 s
            # minimum). 0 = no limit (asyncpg then uses its own 60 s default).
            "connect_timeout_s": 10,
            # TLS mode: disable, allow, prefer, require, verify-ca or
            # verify-full. Unset = libpq default (prefer) and PGSSLMODE is
            # honoured; set here to pin it.
            "sslmode": None,
            # TCP keepalives, so a server that silently disappears after the
            # connection is established is detected in about
            # idle + interval * count seconds instead of the kernel default
            # (2 hours). Applies to the libpq (psycopg2) driver only: the
            # worker loops, the API and migrations; asyncpg has no keepalive
            # settings. 0 on any of them = keep the OS default for that knob.
            "keepalives_idle_s": 60,
            "keepalives_interval_s": 10,
            "keepalives_count": 5,
        },
        "ipfs": {
            # Whether to enable storage and communication on IPFS.
            "enabled": True,
            # Hostname of the IPFS.
            "host": "ipfs",
            # Port of the IPFS service.
            "port": 5001,
            # scheme of the IPFS service
            "scheme": "http",
            # IPFS pubsub topic used for liveness checks.
            "alive_topic": "ALEPH_ALIVE",
            # Delay between connection attempts to other nodes on the network.
            "reconnect_delay": 60,
            # Bootstrap peers for IPFS.
            "peers": [
                "/ip4/51.159.57.71/tcp/4001/p2p/12D3KooWBH3JVSBwHLNzxv7EzniBP3tDmjJaoa3EJBF9wyhZtHt2",
                "/ip4/62.210.93.220/tcp/4001/p2p/12D3KooWLcmvqojHzUnR7rr8YhFKGDD8z7fmsPyBfAm2rT3sFGAF",
            ],
            # Maximum file size for authenticated uploads via /ipfs/add_file, in bytes.
            "max_upload_file_size": DEFAULT_MAX_UPLOAD_FILE_SIZE,
            # Maximum file size for unauthenticated uploads via /ipfs/add_file, in bytes.
            "max_unauthenticated_upload_file_size": DEFAULT_MAX_UNAUTHENTICATED_UPLOAD_FILE_SIZE,
            # Maximum CAR file size for /ipfs/add_car uploads, in bytes.
            # CAR uploads always require a signed STORE message; this cap
            # protects against runaway uploads, not unauthenticated abuse.
            "max_upload_car_size": DEFAULT_MAX_UPLOAD_CAR_SIZE,
            # Pinning service configuration
            "pinning": {
                # Hostname of the IPFS pinning service (if different from main IPFS).
                "host": None,
                # Port of the IPFS pinning service (if different from main IPFS).
                "port": 5001,
                # Scheme of the ipfs pinning service.
                "scheme": "http",
                # NOTE: there is deliberately no pinning timeout here. The
                # aioipfs client ignores read_timeout (see make_ipfs_client),
                # so the pin duration is governed by aioipfs's own session
                # defaults (30 min total / 10 min inter-read).
            },
            # Timeout for file stat requests (seconds)
            "stat_timeout": 30,
            # Randomized delay (in seconds, drawn uniformly from [0, value]) before
            # an IPFS file fetch starts, to spread the thundering herd of CCNs
            # pulling a newly-announced CID from the origin. A small non-zero
            # default flattens the burst across the ~90-node fleet without
            # materially delaying message processing — 5s gives ~18 starts/sec
            # spread instead of all-at-once, and is negligible against typical
            # multi-second pin durations. Set to 0 to disable; raise to 30-60
            # for very large fleets or aggressively bursty workloads.
            "fetch_jitter_seconds": 5,
        },
        "rabbitmq": {
            # Hostname of the RabbitMQ service.
            "host": "rabbitmq",
            # Port of the RabbitMQ service.
            "port": 5672,
            # Username of the RabbitMQ service.
            "username": "aleph-p2p",
            # Password of the RabbitMQ service.
            # Override with RABBITMQ_PASSWORD.
            "password": Item(default="change-me!", envvar="RABBITMQ_PASSWORD"),
            # File holding the password, read with trailing whitespace
            # stripped. Wins over `password` and RABBITMQ_PASSWORD; a missing
            # or empty file is a startup error. Read when a process opens its
            # RabbitMQ connection: automatic reconnects reuse that password,
            # so rotating it takes a restart of the node.
            # Override with RABBITMQ_PASSWORD_FILE.
            "password_file": Item(default=None, envvar="RABBITMQ_PASSWORD_FILE"),
            # Name of the exchange used to publish messages from the node to the P2P network.
            "pub_exchange": "p2p-publish",
            # Name of the exchange used to publish messages from the P2P network to the node.
            "sub_exchange": "p2p-subscribe",
            # Name of the exchange used to publish processed messages (output of the message processor).
            "message_exchange": "aleph-messages",
            # Name of the RabbitMQ exchange used for pending messages (input of the message processor).
            "pending_message_exchange": "aleph-pending-messages",
            # Name of the RabbitMQ exchange used for sync/message events (input of the TX processor).
            "pending_tx_exchange": "aleph-pending-txs",
            # Heartbeat interval in seconds to prevent connection timeouts during long operations.
            "heartbeat": 600,
        },
        "redis": {
            # Hostname of the Redis service.
            "host": "redis",
            # Port of the Redis service.
            "port": 6379,
        },
        "sentry": {
            # Sentry DSN.
            # Override with SENTRY_DSN.
            "dsn": Item(default=None, envvar="SENTRY_DSN"),
            # Sentry trace sample rate.
            "traces_sample_rate": None,
        },
        "perf": {
            # TTL of the cache in front of DB count queries on the messages table.
            "message_count_cache_ttl": 300,
        },
        "websocket": {
            # Maximum concurrent message WebSocket connections.
            "max_message_connections": 10000,
            # Maximum concurrent status WebSocket connections.
            "max_status_connections": 1000,
            # WebSocket heartbeat interval in seconds (ping/pong).
            "heartbeat": 30,
        },
    }


app_config = Config(schema=get_defaults())


def get_config() -> Config:
    return app_config
