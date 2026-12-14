import base64
import hashlib
import logging
import math
import os
import tempfile
from pathlib import Path
from typing import Optional

import aio_pika
import aiofiles
import pydantic
from aiohttp import BodyPartReader, web
from aiohttp.web_request import FileField
from aleph_message.models import ItemHash, ItemType
from pydantic import ValidationError

from aleph.chains.signature_verifier import SignatureVerifier
from aleph.db.accessors.files import (
    count_file_pins,
    get_file,
    get_file_tag,
    get_message_file_pin,
    upsert_file,
)
from aleph.exceptions import AlephStorageException, UnknownHashError
from aleph.schemas.cost_estimation_messages import CostEstimationStoreContent
from aleph.schemas.pending_messages import (
    BasePendingMessage,
    PendingInlineStoreMessage,
    PendingStoreMessage,
)
from aleph.services.cost import get_payment_type, get_total_and_detailed_costs
from aleph.services.cost_validation import validate_balance_for_payment
from aleph.storage import StorageService
from aleph.toolkit.constants import MiB
from aleph.types.db_session import DbSession, DbSessionFactory
from aleph.types.files import FileTag, FileType
from aleph.types.message_status import (
    InsufficientBalanceException,
    InsufficientCreditException,
    InvalidSignature,
)
from aleph.utils import item_type_from_hash, run_in_executor
from aleph.web.controllers.app_state_getters import (
    get_config_from_request,
    get_mq_channel_from_request,
    get_session_factory_from_request,
    get_signature_verifier_from_request,
    get_storage_service_from_request,
)
from aleph.web.controllers.utils import (
    add_grace_period_for_file,
    broadcast_and_process_message,
    broadcast_status_to_http_status,
    mq_make_aleph_message_topic_queue,
    validate_sender_not_blocked,
)

logger = logging.getLogger(__name__)


async def add_ipfs_json_controller(request: web.Request):
    """
    Forward the JSON content to IPFS server and return a hash.

    ---
    summary: Add JSON to IPFS
    tags:
      - Storage
    requestBody:
      required: true
      content:
        application/json:
          schema:
            type: object
    responses:
      '200':
        description: Upload result with IPFS hash
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/FileUploadResponse'
    """
    storage_service = get_storage_service_from_request(request)
    session_factory = get_session_factory_from_request(request)
    config = get_config_from_request(request)
    grace_period = config.storage.grace_period.value

    # Unauthenticated JSON upload, buffered fully in memory by request.json().
    # The app-wide client_max_size is now aiohttp's small default, so lift it to
    # this endpoint's own cap (the unauthenticated content limit) for the body
    # read only. The original request keeps the app state used afterwards.
    body_request = request.clone(
        client_max_size=config.ipfs.max_unauthenticated_upload_file_size.value
    )
    data = await body_request.json()
    with session_factory() as session:
        output = {
            "status": "success",
            "hash": await storage_service.add_json(
                session=session, value=data, engine=ItemType.ipfs
            ),
        }
        add_grace_period_for_file(
            session=session, file_hash=output["hash"], hours=grace_period
        )
        session.commit()

    return web.json_response(output)


async def add_storage_json_controller(request: web.Request):
    """
    Forward the JSON content to storage and return a hash.

    ---
    summary: Add JSON to storage
    tags:
      - Storage
    requestBody:
      required: true
      content:
        application/json:
          schema:
            type: object
    responses:
      '200':
        description: Upload result with storage hash
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/FileUploadResponse'
    """
    storage_service = get_storage_service_from_request(request)
    session_factory = get_session_factory_from_request(request)
    config = get_config_from_request(request)
    grace_period = config.storage.grace_period.value

    # Unauthenticated JSON upload, buffered fully in memory by request.json().
    # The app-wide client_max_size is now aiohttp's small default, so lift it to
    # this endpoint's own cap (the unauthenticated content limit) for the body
    # read only. The original request keeps the app state used afterwards.
    body_request = request.clone(
        client_max_size=config.storage.max_unauthenticated_upload_file_size.value
    )
    data = await body_request.json()
    with session_factory() as session:
        output = {
            "status": "success",
            "hash": await storage_service.add_json(
                session=session, value=data, engine=ItemType.storage
            ),
        }
        add_grace_period_for_file(
            session=session, file_hash=output["hash"], hours=grace_period
        )
        session.commit()

    return web.json_response(output)


async def _verify_message_signature(
    pending_message: BasePendingMessage, signature_verifier: SignatureVerifier
) -> None:
    try:
        await signature_verifier.verify_signature(pending_message)
    except InvalidSignature:
        raise web.HTTPForbidden()


def _verify_user_balance(
    session: DbSession,
    content: CostEstimationStoreContent,
) -> None:
    payment_type = get_payment_type(content)
    message_cost, _ = get_total_and_detailed_costs(session, content, "")
    try:
        validate_balance_for_payment(
            session=session,
            address=content.address,
            message_cost=message_cost,
            payment_type=payment_type,
        )
    except (InsufficientBalanceException, InsufficientCreditException):
        raise web.HTTPPaymentRequired()


class StorageMetadata(pydantic.BaseModel):
    message: PendingInlineStoreMessage
    sync: bool


class UploadedFile:
    def __init__(self, max_size: int):
        self.max_size = max_size
        self.hash = ""
        self.size = 0
        self._hasher = hashlib.sha256()
        self._temp_file_path = None
        self._temp_file = None

    async def open_temp_file(self):
        if not self._temp_file_path:
            raise ValueError("File content has not been validated and read yet.")
        self._temp_file = await aiofiles.open(self._temp_file_path, "rb")
        return self._temp_file

    async def close_temp_file(self):
        if self._temp_file is not None:
            await self._temp_file.close()
            self._temp_file = None

    async def cleanup(self):
        await self.close_temp_file()
        if self._temp_file_path and os.path.exists(self._temp_file_path):
            os.remove(self._temp_file_path)
            self._temp_file_path = None

    async def read_and_validate(self):
        total_read = 0
        chunk_size = 8192

        # From aiofiles changelog:
        # On Python 3.12, aiofiles.tempfile.NamedTemporaryFile now accepts a
        # delete_on_close argument, just like the stdlib version.
        # On Python 3.12, aiofiles.tempfile.NamedTemporaryFile no longer
        # exposes a delete attribute, just like the stdlib version.
        #
        # so we might need to modify this code for python 3.12 at some point

        # it would be ideal to uses aiofiles.tempfile.NamedTemporaryFile but it
        # doesn't seems to be able to support our current workflow
        temp_file = tempfile.NamedTemporaryFile("w+b", delete=False)
        self._temp_file_path = temp_file.name
        temp_file.close()

        async with aiofiles.open(self._temp_file_path, "w+b") as f:
            async for chunk in self._read_chunks(chunk_size):
                total_read += len(chunk)
                if total_read > self.max_size:
                    raise web.HTTPRequestEntityTooLarge(
                        reason="File size exceeds the maximum limit.",
                        max_size=self.max_size,
                        actual_size=total_read,
                    )
                self._hasher.update(chunk)  # Update file hash while reading the file
                await f.write(chunk)

            self.hash = self._hasher.hexdigest()
            self.size = total_read
            await f.seek(0)

    async def _read_chunks(self, chunk_size):
        raise NotImplementedError("Subclasses must implement this method")

    def get_hash(self) -> str:
        return self._hasher.hexdigest()

    def get_temp_file_path(self) -> Path:
        """Return the path of the buffered temp file. Only valid after
        `read_and_validate` has run."""
        if not self._temp_file_path:
            raise ValueError("File content has not been validated and read yet.")
        return Path(self._temp_file_path)


class _MultipartUploadedFromPart(UploadedFile):
    """Common base for files streamed from an aiohttp multipart part.
    Provides the shared `file_field` attribute and the `_read_chunks`
    iteration over the part body."""

    def __init__(self, file_field: BodyPartReader, max_size: int):
        super().__init__(max_size)
        self.file_field = file_field

    async def _read_chunks(self, chunk_size):
        async for chunk in self.file_field.__aiter__():
            yield chunk


class MultipartUploadedFile(_MultipartUploadedFromPart):
    pass


class MultipartUploadedCar(_MultipartUploadedFromPart):
    """Streams a CARv1 multipart part to a temp file while enforcing
    max_upload_car_size. Distinct from MultipartUploadedFile so the
    inherited `hash` field (SHA-256 of bytes) is not surfaced as a
    pseudo-content-hash. For CAR uploads the IPFS root CID is the only
    identifier of record."""


class RawUploadedFile(UploadedFile):
    def __init__(self, request: web.Request, max_size: int):
        super().__init__(max_size)
        self.request = request

    async def _read_chunks(self, chunk_size):
        async for chunk in self.request.content.iter_chunked(chunk_size):
            yield chunk


async def _check_and_add_file(
    session_factory: DbSessionFactory,
    signature_verifier: SignatureVerifier,
    storage_service: StorageService,
    message: Optional[PendingStoreMessage],
    uploaded_file: UploadedFile,
    grace_period: int,
) -> str:
    file_hash = uploaded_file.get_hash()
    # Perform authentication and balance checks
    if message:
        await _verify_message_signature(
            pending_message=message, signature_verifier=signature_verifier
        )
        if not message.item_content:
            raise web.HTTPUnprocessableEntity(reason="Store message content needed")

        try:
            message_content = CostEstimationStoreContent.model_validate_json(
                message.item_content
            )
            message_content.estimated_size_mib = math.ceil((uploaded_file.size / MiB))

            if message_content.item_hash != file_hash:
                raise web.HTTPUnprocessableEntity(
                    reason=f"File hash does not match ({file_hash} != {message_content.item_hash})"
                )
        except ValidationError as e:
            raise web.HTTPUnprocessableEntity(
                reason=f"Invalid store message content: {e.json()}"
            )

        with session_factory() as session:
            _verify_user_balance(
                session=session,
                content=message_content,
            )
    else:
        message_content = None

    temp_file = await uploaded_file.open_temp_file()
    file_content = await temp_file.read()

    if isinstance(file_content, bytes):
        file_bytes = file_content
    elif isinstance(file_content, str):
        file_bytes = file_content.encode("utf-8")
    else:
        raise web.HTTPUnprocessableEntity(
            reason=f"Invalid file content type, got {type(file_content)}"
        )

    await storage_service.add_file_content_to_local_storage(
        file_content=file_bytes, file_hash=file_hash
    )
    await uploaded_file.cleanup()
    with session_factory() as session:
        upsert_file(
            session=session,
            file_hash=file_hash,
            size=len(file_content),
            file_type=FileType.FILE,
        )

        # For files uploaded without authenticated upload, add a grace period of 1 day.
        if message_content is None:
            add_grace_period_for_file(
                session=session, file_hash=file_hash, hours=grace_period
            )

        session.commit()

    return file_hash


async def _make_mq_queue(
    request: web.Request,
    sync: bool,
    routing_key: Optional[str] = None,
) -> Optional[aio_pika.abc.AbstractQueue]:
    if not sync:
        return None

    mq_channel = await get_mq_channel_from_request(request, logger)
    config = get_config_from_request(request)
    return await mq_make_aleph_message_topic_queue(
        channel=mq_channel, config=config, routing_key=routing_key
    )


async def storage_add_file(request: web.Request):
    """
    Upload a file to storage.

    ---
    summary: Upload file to storage
    tags:
      - Storage
    requestBody:
      required: true
      content:
        multipart/form-data:
          schema:
            type: object
            properties:
              file:
                type: string
                format: binary
              metadata:
                type: string
        application/octet-stream:
          schema:
            type: string
            format: binary
    responses:
      '200':
        description: Upload result with file hash
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/FileUploadResponse'
      '400':
        description: Bad request
      '402':
        description: Insufficient balance
      '403':
        description: Sender is blocked by this node
      '413':
        description: File too large
    """
    storage_service = get_storage_service_from_request(request)
    session_factory = get_session_factory_from_request(request)
    signature_verifier = get_signature_verifier_from_request(request)
    config = get_config_from_request(request)
    grace_period = config.storage.grace_period.value
    max_file_size = config.storage.max_file_size.value
    max_unauthenticated_upload_file_size = (
        config.storage.max_unauthenticated_upload_file_size.value
    )
    metadata = None
    uploaded_file: Optional[UploadedFile] = None

    # The app-wide client_max_size is now aiohttp's small default; lift it to
    # this endpoint's own cap for body reading (both the multipart and raw
    # paths). The original request keeps the app state used by the rest of the
    # handler; the clone shares the underlying payload.
    body_request = request.clone(client_max_size=max_file_size)

    try:
        if request.content_type == "multipart/form-data":
            reader = await body_request.multipart()
            async for part in reader:
                if part is None:
                    raise web.HTTPBadRequest(
                        reason="No file field in multipart request"
                    )
                if not isinstance(part, BodyPartReader):
                    raise web.HTTPBadRequest(text="Invalid multipart structure")

                if part.name == "file":
                    uploaded_file = MultipartUploadedFile(part, max_file_size)
                    await uploaded_file.read_and_validate()
                elif part.name == "metadata":
                    metadata = await part.read(decode=True)
        else:
            uploaded_file = RawUploadedFile(
                request=body_request, max_size=max_unauthenticated_upload_file_size
            )
            await uploaded_file.read_and_validate()

        if uploaded_file is None:
            raise web.HTTPBadRequest(
                reason="File should be sent as FormData or Raw Upload"
            )

        max_upload_size = (
            max_unauthenticated_upload_file_size if not metadata else max_file_size
        )
        if uploaded_file.size > max_upload_size:
            raise web.HTTPRequestEntityTooLarge(
                actual_size=uploaded_file.size, max_size=max_upload_size
            )

        uploaded_file.max_size = max_upload_size

        status_code = 200

        if metadata:
            metadata_bytes = (
                metadata.file.read() if isinstance(metadata, FileField) else metadata
            )
            try:
                storage_metadata = StorageMetadata.model_validate_json(metadata_bytes)
            except ValidationError as e:
                raise web.HTTPUnprocessableEntity(
                    reason=f"Could not decode metadata: {e.json()}"
                )

            message = storage_metadata.message
            sync = storage_metadata.sync
            validate_sender_not_blocked(message, config)
        else:
            message = None
            sync = False

        file_hash = await _check_and_add_file(
            session_factory=session_factory,
            signature_verifier=signature_verifier,
            storage_service=storage_service,
            message=message,
            uploaded_file=uploaded_file,
            grace_period=grace_period,
        )
        if message:
            broadcast_status = await broadcast_and_process_message(
                pending_message=message, sync=sync, request=request, logger=logger
            )
            status_code = broadcast_status_to_http_status(broadcast_status)

        output = {"status": "success", "hash": file_hash}
        return web.json_response(data=output, status=status_code)

    finally:
        if uploaded_file is not None:
            await uploaded_file.cleanup()


def assert_file_is_downloadable(
    session: DbSession, file_hash: str, max_file_size: int
) -> None:
    """
    Check if the file is on the aleph.im network and can be downloaded from the API.
    This filters out requests for files outside the network / nonexistent files.
    """
    file_metadata = get_file(session=session, file_hash=file_hash)
    if not file_metadata:
        raise web.HTTPNotFound(text="Not found")

    if file_metadata.size > max_file_size:
        raise web.HTTPRequestEntityTooLarge(
            max_size=max_file_size, actual_size=file_metadata.size
        )


def prepare_content(content):
    return base64.encodebytes(content).decode("utf-8")


async def get_hash(request):
    """
    Get file content by hash (base64 encoded).

    ---
    summary: Get file by hash
    tags:
      - Storage
    parameters:
      - name: file_hash
        in: path
        required: true
        schema:
          type: string
    responses:
      '200':
        description: File content (base64 encoded)
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/StorageHashResponse'
      '400':
        description: Invalid hash
      '404':
        description: File not found
    """
    file_hash = request.match_info.get("file_hash", None)
    if file_hash is None:
        raise web.HTTPBadRequest(text="No hash provided")
    try:
        engine = item_type_from_hash(file_hash)
    except UnknownHashError as e:
        logger.warning(e.args[0])
        raise web.HTTPBadRequest(text="Invalid hash provided")

    config = get_config_from_request(request)
    max_file_size = config.storage.max_file_size.value

    session_factory = get_session_factory_from_request(request)
    with session_factory() as session:
        assert_file_is_downloadable(
            session=session, file_hash=file_hash, max_file_size=max_file_size
        )

    storage_service = get_storage_service_from_request(request)

    try:
        hash_content = await storage_service.get_hash_content(
            file_hash,
            use_network=False,
            use_ipfs=True,
            engine=engine,
            store_value=False,
            timeout=30,
        )
    except AlephStorageException:
        raise web.HTTPNotFound(text=f"No file found for hash {file_hash}")

    content = await run_in_executor(None, prepare_content, hash_content.value)
    result = {
        "status": "success",
        "hash": file_hash,
        "engine": engine,
        "content": content,
    }

    response = await run_in_executor(None, web.json_response, result)
    response.enable_compression()
    return response


async def get_raw_hash(request):
    """
    Get raw file content by hash.

    ---
    summary: Get raw file by hash
    tags:
      - Storage
    parameters:
      - name: file_hash
        in: path
        required: true
        schema:
          type: string
    responses:
      '200':
        description: Raw file content
        content:
          application/octet-stream:
            schema:
              type: string
              format: binary
      '400':
        description: Invalid hash
      '404':
        description: File not found
    """
    file_hash = request.match_info.get("file_hash", None)

    if file_hash is None:
        raise web.HTTPBadRequest(text="No hash provided")

    try:
        engine = item_type_from_hash(file_hash)
    except UnknownHashError:
        raise web.HTTPBadRequest(text="Invalid hash")

    session_factory = get_session_factory_from_request(request)
    with session_factory() as session:
        file_metadata = get_file(session=session, file_hash=file_hash)
        if not file_metadata:
            raise web.HTTPNotFound(text="Not found")

        # For raw downloads, we can support files larger than MAX_FILE_SIZE
        # because we are streaming them.
        # But we still check if the file is known to the DB.
        size = file_metadata.size
        file_type = file_metadata.type
    is_directory = file_type == FileType.DIRECTORY
    content_type = "application/x-tar" if is_directory else "application/octet-stream"

    if request.method == "HEAD":
        headers = {
            "Content-Type": content_type,
            "Accept-Ranges": "none",
        }
        # Don't set Content-Length for directories: the DB stores CumulativeSize
        # but the actual tar archive streamed from IPFS /get has a different size.
        if not is_directory:
            headers["Content-Length"] = str(size)
        return web.Response(status=200, headers=headers)

    storage_service = get_storage_service_from_request(request)

    try:
        content = await storage_service.get_hash_content_iterator(
            file_hash,
            use_network=False,
            use_ipfs=True,
            engine=engine,
            timeout=30,
            file_type=file_type,
        )
    except AlephStorageException as e:
        raise web.HTTPNotFound(text="Not found") from e

    response = web.StreamResponse(
        status=200,
        reason="OK",
    )
    response.content_type = content_type
    # Don't set Content-Length for directories (tar archive size differs from
    # CumulativeSize); aiohttp will use chunked transfer encoding instead.
    if not is_directory:
        response.content_length = size
    response.headers["Accept-Ranges"] = "none"

    await response.prepare(request)

    chunks = content.value
    try:
        async for chunk in chunks:
            await response.write(chunk)
    finally:
        # Close the producer (an async generator) right away, also when the
        # client disconnects mid-download, so it releases what it holds (an
        # S3 connection from the pool, an IPFS response) instead of waiting
        # for the garbage collector.
        aclose = getattr(chunks, "aclose", None)
        if aclose is not None:
            await aclose()

    return response


class FileMetadataResponse(pydantic.BaseModel):
    ref: str
    owner: str
    file_hash: str
    download_url: str
    size: int


async def get_file_metadata_by_message_hash(request: web.Request) -> web.Response:
    """
    Returns the file metadata for a specific STORE message.

    ---
    summary: Get file metadata by message hash
    tags:
      - Storage
    parameters:
      - name: message_hash
        in: path
        required: true
        schema:
          type: string
    responses:
      '200':
        description: File metadata
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/FileMetadataResponse'
      '400':
        description: Invalid hash
      '404':
        description: File not found
    """

    message_hash_str = request.match_info.get("message_hash")
    if not message_hash_str:
        raise web.HTTPBadRequest(text="No hash provided")

    try:
        message_hash = ItemHash(message_hash_str)
    except ValueError:
        raise web.HTTPBadRequest(text="Invalid hash provided")

    session_factory = get_session_factory_from_request(request)
    with session_factory() as session:
        file_pin = get_message_file_pin(session=session, item_hash=message_hash)
        if not file_pin:
            raise web.HTTPNotFound(text=f"No file found for message {message_hash}")
        size = file_pin.file.size

    ref = file_pin.ref if file_pin.ref is not None else message_hash_str

    return web.json_response(
        data=FileMetadataResponse(
            ref=ref,
            owner=file_pin.owner,
            file_hash=file_pin.file_hash,
            download_url=f"/api/v0/storage/raw/{file_pin.file_hash}",
            size=size,
        ).model_dump()
    )


async def get_file_metadata_by_ref(request: web.Request) -> web.Response:
    """
    Returns the latest version of a file using its ref.

    ---
    summary: Get file metadata by ref
    tags:
      - Storage
    parameters:
      - name: ref
        in: path
        required: true
        schema:
          type: string
    responses:
      '200':
        description: File metadata
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/FileMetadataResponse'
      '400':
        description: Invalid parameters
      '404':
        description: File not found
    """

    ref = request.match_info.get("ref")
    if ref is None:
        raise web.HTTPBadRequest(text="ref is required")

    try:
        item_hash = ItemHash(ref)
        tag = FileTag(item_hash)
    except ValueError:
        owner = request.match_info.get("address")
        if owner is None:
            raise web.HTTPBadRequest(text="address is required for user-defined ref")

        tag = FileTag(f"{owner}/{ref}")

    session_factory = get_session_factory_from_request(request)
    with session_factory() as session:
        file_tag = get_file_tag(session=session, tag=tag)
        if not file_tag:
            raise web.HTTPNotFound(text=f"No file found for tag {tag}")

        file_hash = file_tag.file_hash
        owner = file_tag.owner
        size = file_tag.file.size

    # The tag can be either an item hash or <owner>/<ref>
    # We want to return the original ref if possible.
    if "/" in tag:
        ref = tag.split("/", 1)[1]
    else:
        ref = tag

    return web.json_response(
        data=FileMetadataResponse(
            ref=ref,
            owner=owner,
            file_hash=file_hash,
            download_url=f"/api/v0/storage/raw/{file_hash}",
            size=size,
        ).model_dump()
    )


class StoredFileMetadataResponse(pydantic.BaseModel):
    file_hash: str
    type: FileType
    size: int
    download_url: str


async def get_file_metadata(request: web.Request) -> web.Response:
    """
    Returns the metadata for a stored file.

    ---
    summary: Get file metadata by hash
    tags:
      - Storage
    parameters:
      - name: file_hash
        in: path
        required: true
        schema:
          type: string
    responses:
      '200':
        description: File metadata
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/StoredFileMetadataResponse'
      '404':
        description: File not found
    """

    file_hash = request.match_info["file_hash"]

    session_factory = get_session_factory_from_request(request)
    with session_factory() as session:
        stored_file = get_file(session=session, file_hash=file_hash)
        if not stored_file:
            raise web.HTTPNotFound(text=f"No file found for hash {file_hash}")

        return web.json_response(
            data=StoredFileMetadataResponse(
                file_hash=stored_file.hash,
                type=stored_file.type,
                size=stored_file.size,
                download_url=f"/api/v0/storage/raw/{stored_file.hash}",
            ).model_dump()
        )


async def get_file_pins_count(request: web.Request) -> web.Response:
    """
    Get the number of pins for a file.

    ---
    summary: Get file pins count
    tags:
      - Storage
    parameters:
      - name: hash
        in: path
        required: true
        schema:
          type: string
    responses:
      '200':
        description: Number of pins
        content:
          application/json:
            schema:
              type: integer
      '400':
        description: No hash provided
    """
    item_hash = request.match_info.get("hash", None)

    if item_hash is None:
        raise web.HTTPBadRequest(text="No hash provided")

    session_factory = get_session_factory_from_request(request)
    with session_factory() as session:
        count = count_file_pins(session=session, file_hash=item_hash)
    return web.json_response(data=count)


class StorageEngineLimits(pydantic.BaseModel):
    max_file_size: int
    max_unauthenticated_upload_file_size: int


class IpfsEngineLimits(pydantic.BaseModel):
    max_upload_file_size: int
    max_upload_car_size: int
    max_unauthenticated_upload_file_size: int


class UploadLimitsResponse(pydantic.BaseModel):
    storage: StorageEngineLimits
    ipfs: IpfsEngineLimits


async def get_storage_limits(request: web.Request) -> web.Response:
    """
    Return this node's upload size limits, in bytes.

    Lets clients pick the right storage engine for a given file size without
    relying on trial-and-error 413s. These limits are per-node configuration
    and may differ between CCNs, so they should be discovered rather than
    hardcoded. Files larger than ``storage.max_file_size`` must be uploaded
    through the IPFS engine (``/api/v0/ipfs/add_file``).

    ---
    summary: Get upload size limits
    tags:
      - Storage
    responses:
      '200':
        description: Upload size limits in bytes, grouped by storage engine.
        content:
          application/json:
            schema:
              type: object
              properties:
                storage:
                  type: object
                  properties:
                    max_file_size:
                      type: integer
                    max_unauthenticated_upload_file_size:
                      type: integer
                ipfs:
                  type: object
                  properties:
                    max_upload_file_size:
                      type: integer
                    max_upload_car_size:
                      type: integer
                    max_unauthenticated_upload_file_size:
                      type: integer
    """
    config = get_config_from_request(request)

    limits = UploadLimitsResponse(
        storage=StorageEngineLimits(
            max_file_size=config.storage.max_file_size.value,
            max_unauthenticated_upload_file_size=(
                config.storage.max_unauthenticated_upload_file_size.value
            ),
        ),
        ipfs=IpfsEngineLimits(
            max_upload_file_size=config.ipfs.max_upload_file_size.value,
            max_upload_car_size=config.ipfs.max_upload_car_size.value,
            max_unauthenticated_upload_file_size=(
                config.ipfs.max_unauthenticated_upload_file_size.value
            ),
        ),
    )
    return web.json_response(data=limits.model_dump())
