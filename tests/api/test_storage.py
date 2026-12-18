import asyncio
import base64
import datetime as dt
import json
from decimal import Decimal
from io import BytesIO
from typing import Any, Optional

import aiohttp
import meteorjson
import pytest
import pytest_asyncio
from aleph_message.models import Chain, ItemHash
from in_memory_storage_engine import InMemoryStorageEngine

from aleph.chains.signature_verifier import SignatureVerifier
from aleph.db.accessors.files import get_file, upsert_file, upsert_file_tag
from aleph.db.models import AlephBalanceDb
from aleph.storage import StorageService
from aleph.types.db_session import DbSessionFactory
from aleph.types.files import FileTag, FileType
from aleph.types.message_status import MessageStatus
from aleph.utils import make_file_tag
from aleph.web.controllers.app_state_getters import (
    APP_STATE_SIGNATURE_VERIFIER,
    APP_STATE_STORAGE_SERVICE,
)
from aleph.web.controllers.utils import BroadcastStatus, PublicationStatus

IPFS_ADD_FILE_URI = "/api/v0/ipfs/add_file"
IPFS_ADD_JSON_URI = "/api/v0/ipfs/add_json"
STORAGE_ADD_FILE_URI = "/api/v0/storage/add_file"
STORAGE_ADD_JSON_URI = "/api/v0/storage/add_json"

GET_STORAGE_URI = "/api/v0/storage"
GET_STORAGE_RAW_URI = "/api/v0/storage/raw"

FILE_CONTENT = b"Hello earthlings, I come in pieces"
EXPECTED_FILE_SHA256 = (
    "bb6e53f2738e5934b9a2125a9dc3d76211720e5152bdbcd4b236363d18d4f8a3"
)
EXPECTED_FILE_CID = "QmPoBEaYRf2HDHHFsD7tYkCcSdpLbx5CYDgCgDtW4ywhSK"

JSON_CONTENT = {"first name": "Jay", "last_name": "Son"}
EXPECTED_JSON_FILE_SHA256 = (
    "b7c7b2db0bcec890b8c859b2b76e7c998de15e31ccc945bc7425c4bdc091a0b2"
)

MESSAGE_DICT = {
    "chain": "ETH",
    "sender": "0x6dA130FD646f826C1b8080C07448923DF9a79aaA",
    "type": "STORE",
    "channel": "null",
    "signature": "0x2b90dcfa8f93506150df275a4fe670e826be0b4b751badd6ec323648a6a738962f47274f71a9939653fb6d49c25055821f547447fb3b33984a579008d93eca431b",
    "time": 1692193373.7144432,
    "item_type": "inline",
    "item_content": '{"address":"0x6dA130FD646f826C1b8080C07448923DF9a79aaA","time":1692193373.714271,"item_type":"storage","item_hash":"0214e5578f5acb5d36ea62255cbf1157a4bdde7b9612b5db4899b2175e310b6f","mime_type":"text/plain"}',
    "item_hash": "8227acbc2f7c43899efd9f63ea9d8119a4cb142f3ba2db5fe499ccfab86dfaed",
    "content": {
        "address": "0x6dA130FD646f826C1b8080C07448923DF9a79aaA",
        "time": 1692193373.714271,
        "item_type": "storage",
        "item_hash": "0214e5578f5acb5d36ea62255cbf1157a4bdde7b9612b5db4899b2175e310b6f",
        "mime_type": "text/plain",
    },
}


@pytest_asyncio.fixture
async def api_client(ccn_test_aiohttp_app, mocker, aiohttp_client):
    ipfs_service = mocker.AsyncMock()
    ipfs_service.add_bytes = mocker.AsyncMock(return_value=EXPECTED_FILE_CID)
    ipfs_service.add_file = mocker.AsyncMock(return_value=EXPECTED_FILE_CID)
    ipfs_service.get_ipfs_content = mocker.AsyncMock(return_value=FILE_CONTENT)

    async def _mock_ipfs_content_iterator(*args, **kwargs):
        yield FILE_CONTENT

    ipfs_service.get_ipfs_content_iterator = mocker.Mock(
        return_value=_mock_ipfs_content_iterator()
    )
    ipfs_service.storage_client.files.stat = mocker.AsyncMock(
        return_value={
            "Hash": EXPECTED_FILE_CID,
            "Size": 34,
            "CumulativeSize": 42,
            "Blocks": 0,
            "Type": "file",
        }
    )

    ccn_test_aiohttp_app[APP_STATE_STORAGE_SERVICE] = StorageService(
        storage_engine=InMemoryStorageEngine(files={}),
        ipfs_service=ipfs_service,
        node_cache=mocker.AsyncMock(),
    )
    ccn_test_aiohttp_app[APP_STATE_SIGNATURE_VERIFIER] = SignatureVerifier()

    client = await aiohttp_client(ccn_test_aiohttp_app)
    return client


async def add_file_raw_upload(
    api_client,
    session_factory: DbSessionFactory,
    uri: str,
    file_content: bytes,
    expected_file_hash: str,
):
    # Send the file content as raw bytes in the request body
    headers = {"Content-Type": "application/octet-stream"}
    post_response = await api_client.post(uri, data=file_content, headers=headers)
    response_text = await post_response.text()
    assert post_response.status == 200, response_text
    post_response_json = await post_response.json()
    assert post_response_json["status"] == "success"
    file_hash = post_response_json["hash"]
    assert file_hash == expected_file_hash

    # Assert that the file is downloadable
    get_file_response = await api_client.get(f"{GET_STORAGE_RAW_URI}/{file_hash}")
    assert get_file_response.status == 200, await get_file_response.text()
    response_data = await get_file_response.read()

    # Check that the file appears in the DB
    with session_factory() as session:
        file = get_file(session=session, file_hash=file_hash)
        assert file is not None
        assert file.hash == file_hash
        assert file.type == FileType.FILE
        assert file.size == len(file_content)

    assert response_data == file_content


async def add_file(
    api_client,
    session_factory: DbSessionFactory,
    uri: str,
    file_content: bytes,
    expected_file_hash: str,
):
    form_data = aiohttp.FormData()
    form_data.add_field("file", BytesIO(file_content))

    post_response = await api_client.post(uri, data=form_data)
    response_text = await post_response.text()
    assert post_response.status == 200, response_text
    post_response_json = await post_response.json()
    assert post_response_json["status"] == "success"
    file_hash = post_response_json["hash"]
    assert file_hash == expected_file_hash

    # Assert that the file is downloadable
    get_file_response = await api_client.get(f"{GET_STORAGE_RAW_URI}/{file_hash}")
    assert get_file_response.status == 200, await get_file_response.text()
    response_data = await get_file_response.read()

    # Check that the file appears in the DB
    with session_factory() as session:
        file = get_file(session=session, file_hash=file_hash)
        assert file is not None
        assert file.hash == file_hash
        assert file.type == FileType.FILE
        assert file.size == len(file_content)

    assert response_data == file_content


async def add_file_with_message(
    api_client,
    session_factory: DbSessionFactory,
    uri: str,
    file_content: bytes,
    error_code: int,
    balance: int,
    mocker,
):
    mocker.patch(
        "aleph.web.controllers.storage.broadcast_and_process_message",
        return_value=BroadcastStatus(
            publication_status=PublicationStatus.from_failures([]),
            message_status=MessageStatus.PROCESSED,
        ),
    )

    with session_factory() as session:
        session.add(
            AlephBalanceDb(
                address="0x6dA130FD646f826C1b8080C07448923DF9a79aaA",
                chain=Chain.ETH,
                balance=Decimal(balance),
                eth_height=0,
            )
        )
        session.commit()

    form_data = aiohttp.FormData()

    form_data.add_field("file", BytesIO(file_content))
    data = {
        "message": MESSAGE_DICT,
        "sync": True,
    }
    form_data.add_field("metadata", json.dumps(data), content_type="application/json")

    response = await api_client.post(uri, data=form_data)
    response_text = await response.text()
    assert response.status == error_code, response_text


async def add_file_with_message_202(
    api_client,
    session_factory: DbSessionFactory,
    uri: str,
    file_content: bytes,
    size: str,
    error_code: int,
    balance: int,
    mocker,
):
    mocker.patch(
        "aleph.web.controllers.storage.broadcast_and_process_message",
        return_value=BroadcastStatus(
            publication_status=PublicationStatus.from_failures([]),
            message_status=MessageStatus.PENDING,
        ),
    )
    with session_factory() as session:
        session.add(
            AlephBalanceDb(
                address="0x6dA130FD646f826C1b8080C07448923DF9a79aaA",
                chain=Chain.ETH,
                balance=Decimal(balance),
                eth_height=0,
            )
        )
        session.commit()

    form_data = aiohttp.FormData()

    form_data.add_field("file", BytesIO(file_content))

    data = {
        "message": MESSAGE_DICT,
        "file_size": int(size),
        "sync": True,
    }
    form_data.add_field("metadata", json.dumps(data), content_type="application/json")
    response = await api_client.post(uri, data=form_data)
    assert response.status == error_code, await response.text()


@pytest.mark.asyncio
async def test_storage_add_file_rejects_blocked_sender(
    api_client, session_factory: DbSessionFactory, mock_config, mocker
):
    mock_config.aleph.blocked_senders.value = [str(MESSAGE_DICT["sender"]).lower()]
    broadcast = mocker.patch(
        "aleph.web.controllers.storage.broadcast_and_process_message"
    )

    form_data = aiohttp.FormData()
    form_data.add_field("file", BytesIO(FILE_CONTENT))
    form_data.add_field(
        "metadata",
        json.dumps({"message": MESSAGE_DICT, "sync": False}),
        content_type="application/json",
    )

    response = await api_client.post(STORAGE_ADD_FILE_URI, data=form_data)
    body = await response.text()
    assert response.status == 403, body
    assert "Sender is blocked by this node" in body
    broadcast.assert_not_called()

    with session_factory() as session:
        assert get_file(session=session, file_hash=EXPECTED_FILE_SHA256) is None


@pytest.mark.asyncio
async def test_storage_add_file(api_client, session_factory: DbSessionFactory):
    await add_file(
        api_client,
        session_factory,
        uri=STORAGE_ADD_FILE_URI,
        file_content=FILE_CONTENT,
        expected_file_hash=EXPECTED_FILE_SHA256,
    )


@pytest.mark.asyncio
async def test_storage_add_file_raw_upload(
    api_client, session_factory: DbSessionFactory
):
    await add_file_raw_upload(
        api_client,
        session_factory,
        uri=STORAGE_ADD_FILE_URI,
        file_content=FILE_CONTENT,
        expected_file_hash=EXPECTED_FILE_SHA256,
    )


@pytest.mark.parametrize(
    "file_content, expected_hash, size, error_code, balance",
    [
        (
            b"Hello Aleph.im\n",
            "0214e5578f5acb5d36ea62255cbf1157a4bdde7b9612b5db4899b2175e310b6f",
            None,
            "402",
            "0",
        ),
        (
            b"Hello Aleph.im\n",
            "0214e5578f5acb5d36ea62255cbf1157a4bdde7b9612b5db4899b2175e310b6f",
            None,
            "200",
            "1000",
        ),
    ],
)
@pytest.mark.asyncio
async def test_storage_add_file_with_message(
    api_client,
    fixture_product_prices_aggregate_in_db,
    fixture_settings_aggregate_in_db,
    session_factory: DbSessionFactory,
    file_content,
    expected_hash,
    size: Optional[int],
    error_code,
    balance,
    mocker,
):
    await add_file_with_message(
        api_client,
        session_factory,
        uri=STORAGE_ADD_FILE_URI,
        file_content=file_content,
        error_code=int(error_code),
        balance=int(balance),
        mocker=mocker,
    )


@pytest.mark.parametrize(
    "file_content, expected_hash, size, error_code, balance",
    [
        (
            b"Hello Aleph.im\n",
            "0214e5578f5acb5d36ea62255cbf1157a4bdde7b9612b5db4899b2175e310b6f",
            "15",
            "202",
            "1000",
        ),
    ],
)
@pytest.mark.asyncio
async def test_storage_add_file_with_message_202(
    api_client,
    session_factory: DbSessionFactory,
    file_content,
    expected_hash,
    size,
    error_code,
    balance,
    mocker,
    fixture_product_prices_aggregate_in_db,
    fixture_settings_aggregate_in_db,
):
    await add_file_with_message_202(
        api_client,
        session_factory,
        uri=STORAGE_ADD_FILE_URI,
        file_content=file_content,
        size=size,
        error_code=int(error_code),
        balance=int(balance),
        mocker=mocker,
    )


@pytest.mark.asyncio
async def test_ipfs_add_file(api_client, session_factory: DbSessionFactory):
    await add_file(
        api_client,
        session_factory,
        uri=IPFS_ADD_FILE_URI,
        file_content=FILE_CONTENT,
        expected_file_hash=EXPECTED_FILE_CID,
    )


async def add_json(
    api_client,
    session_factory: DbSessionFactory,
    uri: str,
    json: Any,
    expected_file_hash: ItemHash,
):
    serialized_json = meteorjson.dumps(json)

    post_response = await api_client.post(uri, json=json)
    assert post_response.status == 200, await post_response.text()
    post_response_json = await post_response.json()
    assert post_response_json["status"] == "success"
    file_hash = post_response_json["hash"]
    assert file_hash == expected_file_hash

    # Assert that the JSON content is gettable
    get_json_response = await api_client.get(f"{GET_STORAGE_URI}/{file_hash}")
    assert get_json_response.status == 200

    response_json = await get_json_response.json()
    assert response_json["status"] == "success"
    assert response_json["hash"] == file_hash
    assert response_json["engine"] == expected_file_hash.item_type.value
    assert base64.b64decode(response_json["content"]) == serialized_json

    # Assert that the corresponding file is downloadable
    get_file_response = await api_client.get(f"{GET_STORAGE_RAW_URI}/{file_hash}")
    assert get_file_response.status == 200
    assert await get_file_response.read() == serialized_json

    # Check that the file appears in the DB
    with session_factory() as session:
        file = get_file(session=session, file_hash=file_hash)
        assert file is not None
        assert file.hash == file_hash
        assert file.type == FileType.FILE

    # Ch


@pytest.mark.asyncio
async def test_storage_add_json(api_client, session_factory: DbSessionFactory):
    await add_json(
        api_client,
        session_factory,
        uri=STORAGE_ADD_JSON_URI,
        json=JSON_CONTENT,
        expected_file_hash=ItemHash(EXPECTED_JSON_FILE_SHA256),
    )


@pytest.mark.asyncio
async def test_get_raw_hash_head(api_client, session_factory: DbSessionFactory, mocker):
    from aleph.db.accessors.files import upsert_file
    from aleph.toolkit.constants import DEFAULT_MAX_FILE_SIZE

    # 1. Test standard file
    file_content = b"Some content"
    file_hash = "0214e5578f5acb5d36ea62255cbf1157a4bdde7b9612b5db4899b2175e310b6f"
    with session_factory() as session:
        upsert_file(
            session=session,
            file_hash=file_hash,
            size=len(file_content),
            file_type=FileType.FILE,
        )
        session.commit()

    response = await api_client.head(f"{GET_STORAGE_RAW_URI}/{file_hash}")
    assert response.status == 200
    assert response.headers["Content-Length"] == str(len(file_content))
    assert response.headers["Accept-Ranges"] == "none"
    # HEAD response should not have a body
    assert await response.read() == b""

    # 2. Test large file (> 100MB)
    large_file_size = DEFAULT_MAX_FILE_SIZE + 1024
    large_file_hash = "a" * 64
    large_file_content = b"a" * large_file_size
    with session_factory() as session:
        upsert_file(
            session=session,
            file_hash=large_file_hash,
            size=large_file_size,
            file_type=FileType.FILE,
        )
        session.commit()

    storage_service = api_client.app[APP_STATE_STORAGE_SERVICE]
    await storage_service.storage_engine.write(large_file_hash, large_file_content)

    # This should succeed for HEAD even if it's over DEFAULT_MAX_FILE_SIZE
    response = await api_client.head(f"{GET_STORAGE_RAW_URI}/{large_file_hash}")
    assert response.status == 200
    assert response.headers["Content-Length"] == str(large_file_size)

    # GET should now work as well (since we added streaming)
    response = await api_client.get(f"{GET_STORAGE_RAW_URI}/{large_file_hash}")
    assert response.status == 200
    assert response.headers["Content-Length"] == str(large_file_size)
    assert response.headers["Content-Type"] == "application/octet-stream"
    assert response.headers["Accept-Ranges"] == "none"

    # 3. Verify it doesn't load content for HEAD
    # We can mock storage_service.get_hash_content and ensure it's not called
    storage_service = api_client.app[APP_STATE_STORAGE_SERVICE]
    mocker.patch.object(storage_service, "get_hash_content", mocker.AsyncMock())

    await api_client.head(f"{GET_STORAGE_RAW_URI}/{file_hash}")
    storage_service.get_hash_content.assert_not_called()

    await api_client.get(f"{GET_STORAGE_RAW_URI}/{file_hash}")
    storage_service.get_hash_content.assert_called_once()


@pytest.mark.asyncio
async def test_get_raw_hash_streaming(
    api_client, session_factory: DbSessionFactory, mocker
):
    from aleph.db.accessors.files import upsert_file
    from aleph.schemas.message_content import ContentSource, StreamContent

    file_content = b"Streaming content"
    file_hash = "0214e5578f5acb5d36ea62255cbf1157a4bdde7b9612b5db4899b2175e310b6f"

    with session_factory() as session:
        upsert_file(
            session=session,
            file_hash=file_hash,
            size=len(file_content),
            file_type=FileType.FILE,
        )
        session.commit()

    async def mock_iterator():
        # yield in chunks
        yield file_content[:5]
        yield file_content[5:]

    storage_service = api_client.app[APP_STATE_STORAGE_SERVICE]
    mocker.patch.object(
        storage_service,
        "get_hash_content_iterator",
        mocker.AsyncMock(
            return_value=StreamContent(
                hash=file_hash, value=mock_iterator(), source=ContentSource.DB
            )
        ),
    )

    response = await api_client.get(f"{GET_STORAGE_RAW_URI}/{file_hash}")
    assert response.status == 200
    assert response.headers["Content-Length"] == str(len(file_content))
    assert await response.read() == file_content

    storage_service.get_hash_content_iterator.assert_called_once()


@pytest.mark.asyncio
async def test_get_raw_hash_streaming_closes_iterator_on_disconnect(
    api_client, session_factory: DbSessionFactory, mocker
):
    """A failed write (client gone) closes the content iterator at once.

    The test holds a reference to the generator, so only an explicit
    aclose() by the handler (not garbage collection) runs its finally block.
    """
    from aiohttp import web

    from aleph.db.accessors.files import upsert_file
    from aleph.schemas.message_content import ContentSource, StreamContent

    file_content = b"Streaming content"
    file_hash = "0214e5578f5acb5d36ea62255cbf1157a4bdde7b9612b5db4899b2175e310b6f"

    with session_factory() as session:
        upsert_file(
            session=session,
            file_hash=file_hash,
            size=len(file_content),
            file_type=FileType.FILE,
        )
        session.commit()

    closed = asyncio.Event()

    async def mock_iterator():
        try:
            yield file_content[:5]
            yield file_content[5:]
        finally:
            closed.set()

    iterator = mock_iterator()
    storage_service = api_client.app[APP_STATE_STORAGE_SERVICE]
    mocker.patch.object(
        storage_service,
        "get_hash_content_iterator",
        mocker.AsyncMock(
            return_value=StreamContent(
                hash=file_hash, value=iterator, source=ContentSource.DB
            )
        ),
    )
    mocker.patch.object(
        web.StreamResponse,
        "write",
        mocker.AsyncMock(side_effect=ConnectionResetError("client went away")),
    )

    try:
        response = await api_client.get(f"{GET_STORAGE_RAW_URI}/{file_hash}")
        await response.read()
    except aiohttp.ClientError:
        pass

    await asyncio.wait_for(closed.wait(), timeout=2)
    assert iterator is not None


@pytest.mark.asyncio
async def test_get_raw_hash_directory_head(
    api_client, session_factory: DbSessionFactory
):
    """HEAD on a directory CID returns application/x-tar and no Content-Length."""
    from aleph.db.accessors.files import upsert_file

    dir_hash = "QmecrKriwJEq4sCapKfr3nqXSHib6RP2XRmNqsvjznPqZ5"
    with session_factory() as session:
        upsert_file(
            session=session,
            file_hash=dir_hash,
            size=104726723,
            file_type=FileType.DIRECTORY,
        )
        session.commit()

    response = await api_client.head(f"{GET_STORAGE_RAW_URI}/{dir_hash}")
    assert response.status == 200
    assert response.headers["Content-Type"] == "application/x-tar"
    assert response.headers["Accept-Ranges"] == "none"
    # Directories must not set Content-Length (CumulativeSize != tar archive size)
    assert "Content-Length" not in response.headers
    assert await response.read() == b""


@pytest.mark.asyncio
async def test_get_raw_hash_directory_streaming(
    api_client, session_factory: DbSessionFactory, mocker
):
    """GET on a directory CID streams tar content with no Content-Length."""
    from aleph.db.accessors.files import upsert_file
    from aleph.schemas.message_content import ContentSource, StreamContent

    tar_content = b"fake tar archive data"
    dir_hash = "QmecrKriwJEq4sCapKfr3nqXSHib6RP2XRmNqsvjznPqZ5"

    with session_factory() as session:
        upsert_file(
            session=session,
            file_hash=dir_hash,
            size=104726723,
            file_type=FileType.DIRECTORY,
        )
        session.commit()

    async def mock_iterator():
        yield tar_content[:10]
        yield tar_content[10:]

    storage_service = api_client.app[APP_STATE_STORAGE_SERVICE]
    mocker.patch.object(
        storage_service,
        "get_hash_content_iterator",
        mocker.AsyncMock(
            return_value=StreamContent(
                hash=dir_hash, value=mock_iterator(), source=ContentSource.IPFS
            )
        ),
    )

    response = await api_client.get(f"{GET_STORAGE_RAW_URI}/{dir_hash}")
    assert response.status == 200
    assert response.headers["Content-Type"] == "application/x-tar"
    assert "Content-Length" not in response.headers
    assert await response.read() == tar_content

    storage_service.get_hash_content_iterator.assert_called_once()
    call_kwargs = storage_service.get_hash_content_iterator.call_args
    assert call_kwargs.kwargs["file_type"] == FileType.DIRECTORY


@pytest.mark.asyncio
async def test_ipfs_add_json(api_client, session_factory: DbSessionFactory):
    await add_json(
        api_client,
        session_factory,
        uri=IPFS_ADD_JSON_URI,
        json=JSON_CONTENT,
        # Note: we mock the call to the IPFS daemon, so we reuse the same CID to avoid
        # creating a second fixture.
        expected_file_hash=ItemHash(EXPECTED_FILE_CID),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ref",
    [
        "my-file",  # Custom string
        "b" * 64,  # Item hash
    ],
)
async def test_get_file_by_ref(api_client, session_factory: DbSessionFactory, ref: str):
    owner = "0x1234567890123456789012345678901234567890"
    file_hash = "a" * 64
    file_content = b"hello aleph"

    tag = make_file_tag(owner, ref, file_hash)

    # Setup: Insert file and tag in DB
    with session_factory() as session:
        upsert_file(session, file_hash, size=len(file_content), file_type=FileType.FILE)
        upsert_file_tag(
            session,
            tag,
            owner,
            file_hash,
            last_updated=dt.datetime.now(dt.timezone.utc),
        )
        session.commit()

    # Mock storage service to return our content
    storage_service = api_client.app[APP_STATE_STORAGE_SERVICE]
    await storage_service.storage_engine.write(file_hash, file_content)

    # Test GET
    url = f"/api/v0/storage/by-ref/{tag}"
    async with api_client.get(url) as response:
        assert response.status == 200, await response.read()
        data = await response.json()
        assert data["ref"] == ref
        assert data["owner"] == owner
        assert data["file_hash"] == file_hash
        assert data["download_url"] == f"/api/v0/storage/raw/{file_hash}"
        assert data["size"] == len(file_content)

    # Test HEAD
    async with api_client.head(url) as response:
        assert response.status == 200
        # HEAD on JSON response returns headers for the JSON body, not the file.
        assert response.headers["Content-Type"] == "application/json; charset=utf-8"
        body = await response.read()
        assert body == b""


@pytest.mark.asyncio
async def test_get_file_by_ref_updates(api_client, session_factory: DbSessionFactory):
    owner = "0x1234567890123456789012345678901234567890"
    ref = "my-file"
    tag = FileTag(f"{owner}/{ref}")

    storage_service = api_client.app[APP_STATE_STORAGE_SERVICE]

    # Version 1
    file_hash_v1 = "1" * 64
    file_content_v1 = b"version 1"
    with session_factory() as session:
        upsert_file(
            session, file_hash_v1, size=len(file_content_v1), file_type=FileType.FILE
        )
        upsert_file_tag(
            session,
            tag,
            owner,
            file_hash_v1,
            last_updated=dt.datetime.now(dt.timezone.utc),
        )
        session.commit()
    await storage_service.storage_engine.write(file_hash_v1, file_content_v1)

    # Version 2
    file_hash_v2 = "2" * 64
    file_content_v2 = b"version 2"
    with session_factory() as session:
        upsert_file(
            session, file_hash_v2, size=len(file_content_v2), file_type=FileType.FILE
        )
        upsert_file_tag(
            session,
            tag,
            owner,
            file_hash_v2,
            last_updated=dt.datetime.now(dt.timezone.utc)
            + dt.timedelta(seconds=1),  # Ensure it's later
        )
        session.commit()
    await storage_service.storage_engine.write(file_hash_v2, file_content_v2)

    # Test GET - should return version 2
    url = f"/api/v0/storage/by-ref/{owner}/{ref}"
    async with api_client.get(url) as response:
        assert response.status == 200
        data = await response.json()
        assert data["file_hash"] == file_hash_v2
        assert data["size"] == len(file_content_v2)


@pytest.mark.asyncio
async def test_get_file_metadata_by_message_hash(
    api_client, session_factory: DbSessionFactory
):
    from aleph.db.accessors.files import insert_message_file_pin

    message_hash = "1" * 64
    file_hash = "2" * 64
    owner = "0x1234567890123456789012345678901234567890"
    ref = "my-ref"
    file_size = 1024

    with session_factory() as session:
        upsert_file(
            session=session,
            file_hash=file_hash,
            size=file_size,
            file_type=FileType.FILE,
        )
        insert_message_file_pin(
            session=session,
            file_hash=file_hash,
            owner=owner,
            item_hash=message_hash,
            ref=ref,
            created=dt.datetime.now(dt.timezone.utc),
        )
        session.commit()

    # 1. Test successful retrieval
    url = f"/api/v0/storage/by-message-hash/{message_hash}"
    async with api_client.get(url) as response:
        assert response.status == 200
        data = await response.json()
        assert data["ref"] == ref
        assert data["owner"] == owner
        assert data["file_hash"] == file_hash
        assert data["download_url"] == f"/api/v0/storage/raw/{file_hash}"
        assert data["size"] == file_size

    # 2. Test 404 for non-existent message
    other_hash = "3" * 64
    url_404 = f"/api/v0/storage/by-message-hash/{other_hash}"
    async with api_client.get(url_404) as response:
        assert response.status == 404

    # 3. Test 400 for invalid hash
    url_400 = "/api/v0/storage/by-message-hash/invalid-hash"
    async with api_client.get(url_400) as response:
        assert response.status == 400


@pytest.mark.asyncio
async def test_get_file_metadata(api_client, session_factory: DbSessionFactory):
    file_hash = "a" * 64
    file_size = 2048

    # 1. Test 404 for non-existent file
    url_404 = f"/api/v0/storage/metadata/{file_hash}"
    async with api_client.get(url_404) as response:
        assert response.status == 404

    # 2. Test successful retrieval for a regular file
    with session_factory() as session:
        upsert_file(
            session=session,
            file_hash=file_hash,
            size=file_size,
            file_type=FileType.FILE,
        )
        session.commit()

    url = f"/api/v0/storage/metadata/{file_hash}"
    async with api_client.get(url) as response:
        assert response.status == 200
        data = await response.json()
        assert data["file_hash"] == file_hash
        assert data["type"] == "file"
        assert data["size"] == file_size
        assert data["download_url"] == f"/api/v0/storage/raw/{file_hash}"

    # 3. Test successful retrieval for a directory
    dir_hash = "QmecrKriwJEq4sCapKfr3nqXSHib6RP2XRmNqsvjznPqZ5"
    dir_size = 104726723
    with session_factory() as session:
        upsert_file(
            session=session,
            file_hash=dir_hash,
            size=dir_size,
            file_type=FileType.DIRECTORY,
        )
        session.commit()

    url_dir = f"/api/v0/storage/metadata/{dir_hash}"
    async with api_client.get(url_dir) as response:
        assert response.status == 200
        data = await response.json()
        assert data["file_hash"] == dir_hash
        assert data["type"] == "dir"
        assert data["size"] == dir_size
        assert data["download_url"] == f"/api/v0/storage/raw/{dir_hash}"


# The app-wide client_max_size is now aiohttp's 1 MiB default; these guard the
# per-route caps that keep the larger endpoints working after that change.
_ONE_MIB = 1024 * 1024


@pytest.mark.asyncio
async def test_add_storage_json_above_global_cap(
    api_client, session_factory: DbSessionFactory
):
    """JSON larger than the app-wide client_max_size (1 MiB) but within the
    unauthenticated limit must be accepted. add_storage_json reads the body
    with request.json() (buffered), which aiohttp gates by client_max_size on
    every version, so this actively guards the per-route lift even on the
    pinned aiohttp 3.13.x. Without the lift the request would 413 at 1 MiB.
    """
    big_json = {"data": "x" * (2 * _ONE_MIB)}  # ~2 MiB, above the 1 MiB global
    response = await api_client.post(STORAGE_ADD_JSON_URI, json=big_json)
    assert response.status == 200, await response.text()


@pytest.mark.asyncio
async def test_add_storage_json_above_unauthenticated_cap(
    api_client, session_factory: DbSessionFactory
):
    """JSON larger than max_unauthenticated_upload_file_size (25 MiB) is still
    rejected, so the per-route lift raises the cap rather than removing it."""
    huge_json = {"data": "x" * (26 * _ONE_MIB)}  # ~26 MiB, above the 25 MiB cap
    response = await api_client.post(STORAGE_ADD_JSON_URI, json=huge_json)
    assert response.status == 413, await response.text()


@pytest.mark.asyncio
async def test_storage_add_file_above_global_cap(
    api_client, session_factory: DbSessionFactory
):
    """A multipart file upload larger than the app-wide client_max_size (1 MiB)
    but within the unauthenticated limit succeeds. Guards the per-route lift on
    aiohttp >= 3.14 (production); on 3.13.x multipart was never gated by the
    global cap.
    """
    form = aiohttp.FormData()
    form.add_field("file", BytesIO(b"\0" * (2 * _ONE_MIB)))  # above the 1 MiB global
    response = await api_client.post(STORAGE_ADD_FILE_URI, data=form)
    assert response.status == 200, await response.text()


STORAGE_LIMITS_URI = "/api/v0/storage/limits.json"


@pytest.mark.asyncio
async def test_get_storage_limits(api_client):
    """The limits endpoint exposes the node's configured upload caps, grouped
    by storage engine, straight from config."""
    from aleph.toolkit.constants import (
        DEFAULT_MAX_FILE_SIZE,
        DEFAULT_MAX_UNAUTHENTICATED_UPLOAD_FILE_SIZE,
        DEFAULT_MAX_UPLOAD_CAR_SIZE,
        DEFAULT_MAX_UPLOAD_FILE_SIZE,
    )

    response = await api_client.get(STORAGE_LIMITS_URI)
    assert response.status == 200, await response.text()

    data = await response.json()
    assert data == {
        "storage": {
            "max_file_size": DEFAULT_MAX_FILE_SIZE,
            "max_unauthenticated_upload_file_size": (
                DEFAULT_MAX_UNAUTHENTICATED_UPLOAD_FILE_SIZE
            ),
        },
        "ipfs": {
            "max_upload_file_size": DEFAULT_MAX_UPLOAD_FILE_SIZE,
            "max_upload_car_size": DEFAULT_MAX_UPLOAD_CAR_SIZE,
            "max_unauthenticated_upload_file_size": (
                DEFAULT_MAX_UNAUTHENTICATED_UPLOAD_FILE_SIZE
            ),
        },
    }


@pytest.mark.asyncio
async def test_get_storage_limits_not_captured_by_hash_route(api_client):
    """ "limits.json" must hit the limits handler, not the /storage/{file_hash}
    route (which would treat it as a file hash)."""
    response = await api_client.get(STORAGE_LIMITS_URI)
    assert response.status == 200, await response.text()
    assert "storage" in await response.json()
