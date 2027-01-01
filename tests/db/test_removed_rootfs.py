import datetime as dt

import pytest
from aleph_message.models.execution.volume import VolumePersistence

from aleph.db.accessors.vms import get_vms_dependent_volumes
from aleph.db.models import MessageStatusDb, RootfsVolumeDb, VmInstanceDb
from aleph.types.db_session import DbSessionFactory
from aleph.types.message_status import MessageStatus

IMAGE = "ab" * 32


def _instance(item_hash: str) -> VmInstanceDb:
    return VmInstanceDb(
        item_hash=item_hash,
        owner="owner",
        allow_amend=False,
        environment_reproducible=False,
        environment_internet=True,
        environment_aleph_api=False,
        environment_shared_cache=False,
        resources_vcpus=1,
        resources_memory=1024,
        resources_seconds=30,
        created=dt.datetime.now(dt.UTC),
        rootfs=RootfsVolumeDb(
            parent_ref=IMAGE,
            parent_use_latest=False,
            size_mib=1024,
            persistence=VolumePersistence.host,
        ),
    )


@pytest.mark.parametrize("other", [None, *MessageStatus])
def test_removed_rootfs_does_not_mask_another_dependency(
    session_factory: DbSessionFactory, other
):
    with session_factory() as session:
        for key, status in [("11" * 32, MessageStatus.REMOVED), ("22" * 32, other)]:
            session.add(_instance(key))
            if status is not None:
                session.add(
                    MessageStatusDb(
                        item_hash=key,
                        status=status,
                        reception_time=dt.datetime.now(dt.UTC),
                    )
                )
        session.flush()
        dependency = get_vms_dependent_volumes(session, IMAGE)
        if other in (MessageStatus.REMOVED, MessageStatus.FORGOTTEN):
            assert dependency is None
        else:
            assert dependency is not None
            assert dependency.item_hash == "22" * 32
