"""Write-audit-publish on Iceberg branches.

A batch is written to its own branch, cut from main. Nobody reading main sees it until
publish(), which fast-forwards main to the audited snapshot and records the pipeline's progress
in table properties, in one commit. If main moved in the meantime, publish() refuses instead of
throwing that commit away. The catalog would reject the commit anyway (PyIceberg sends the
expected main snapshot id as a commit requirement); checking first gives a clearer error.
"""

from __future__ import annotations

from pyiceberg.table import Table
from pyiceberg.table.update.snapshot import ManageSnapshots


class PublishConflict(Exception):
    pass


def branch_name(batch_id: int) -> str:
    return f"audit-{batch_id:05d}"


def open_branch(table: Table, name: str) -> int:
    """Cut `name` from main and return main's snapshot id at that moment.

    A branch with the same name left over from a failed attempt is dropped first; the failed
    attempt's snapshots stay in the table's history until they're expired.
    """
    table.refresh()
    if name in table.refs():
        table.manage_snapshots().remove_branch(name).commit()
    base = table.current_snapshot().snapshot_id
    table.manage_snapshots().create_branch(base, name).commit()
    return base


def publish(
    table: Table, name: str, base_snapshot_id: int, audited_snapshot_id: int, properties: dict
) -> None:
    table.refresh()
    main = table.current_snapshot().snapshot_id
    if main != base_snapshot_id:
        raise PublishConflict(
            f"main moved from {base_snapshot_id} to {main} after {name} was cut; stage it again"
        )
    head = table.refs()[name].snapshot_id
    if head != audited_snapshot_id:
        raise PublishConflict(f"{name} got a new commit after it was audited")

    tx = table.transaction()
    ManageSnapshots(tx).set_current_snapshot(snapshot_id=head).remove_branch(name).commit()
    tx.set_properties(properties)
    tx.commit_transaction()
