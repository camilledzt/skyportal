__all__ = ["SyncCopyMixin", "parse_sync_marker", "build_sync_marker"]

import sqlalchemy as sa

# Marker format:  <instance>:<author_username>:<kind>:<local_id>
#   - instance:   sender's this_instance_name() (from app.title, lowercased)
#   - author:     sender's author username, no ':' allowed
#   - kind:       'comment', 'classification', 'filter', 'source', 'photometry'
#   - local_id:   integer PK of the record on the sender
# Example:        icare:alice:comment:5012
# Senders validate before emitting; receivers refuse malformed markers.
MARKER_KINDS = ("comment", "classification", "filter", "source", "photometry")


class SyncCopyError(ValueError):
    pass


def build_sync_marker(instance: str, author: str, kind: str, local_id: int) -> str:
    if ":" in instance or ":" in author:
        raise SyncCopyError("Neither instance name nor author may contain ':'.")
    if kind not in MARKER_KINDS:
        raise SyncCopyError(f"Unknown sync marker kind: {kind!r}.")
    return f"{instance}:{author}:{kind}:{int(local_id)}"


def parse_sync_marker(marker: str) -> tuple[str, str, str, int]:
    """Return ``(instance, author, kind, local_id)`` or raise SyncCopyError."""
    if not marker:
        raise SyncCopyError("Empty sync marker.")
    parts = marker.split(":")
    if len(parts) != 4:
        raise SyncCopyError(f"Malformed sync marker: {marker!r}.")
    instance, author, kind, local_id_s = parts
    if kind not in MARKER_KINDS:
        raise SyncCopyError(f"Unknown kind in marker: {marker!r}.")
    try:
        local_id = int(local_id_s)
    except ValueError as exc:
        raise SyncCopyError(f"Non-integer local id in marker: {marker!r}.") from exc
    return instance, author, kind, local_id


class SyncCopyMixin:
    """One column that identifies a record as a copy received from another
    SkyPortal instance through a group sync link.

    The marker encodes sender instance, author and record kind/id (see
    ``build_sync_marker``); parsing is done at display time. The receiver's
    PeerInstance (for the local "from <label>" badge) is resolved via the
    copy's bot author on the GroupSyncLink, not stored on the row.

    Uniqueness is enforced by a PARTIAL index in the alembic migration
    (``WHERE sync_marker IS NOT NULL``), so NULL rows are not indexed.
    """

    sync_marker = sa.Column(
        sa.String,
        nullable=True,
        doc=(
            "Origin marker '<sender_instance>:<author>:<kind>:<local_id>'. "
            "NULL on locally-authored records."
        ),
    )

    @property
    def is_sync_copy(self) -> bool:
        return self.sync_marker is not None

    def parse_marker(self) -> tuple[str, str, str, int] | None:
        """Return ``(instance, author, kind, local_id)`` or None if not a copy."""
        if not self.sync_marker:
            return None
        return parse_sync_marker(self.sync_marker)

    def sync_author_display(self) -> str | None:
        """Render ``"<author> @ <sender_instance>"`` from the marker."""
        parsed = self.parse_marker()
        if parsed is None:
            return None
        instance, author, _, _ = parsed
        return f"{author} @ {instance}"
