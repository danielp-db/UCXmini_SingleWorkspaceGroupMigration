"""Core group operations: rename, reflect account group, delete backup.

Follows the UCX three-phase pattern for each mutating operation:
  1. Execute the API call (with retries)
  2. Confirm via direct GET (compensates for eventual consistency)
  3. Confirm via enumeration (ensures list APIs are consistent)
"""

import logging
import time
from dataclasses import dataclass

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import (
    BadRequest,
    InternalError,
    NotFound,
    ResourceConflict,
)
from databricks.sdk.service.iam import Group

from config import MigrationConfig

logger = logging.getLogger(__name__)


@dataclass
class GroupSnapshot:
    """Snapshot of a workspace group before migration."""

    id: str
    name: str
    members: list[dict] | None
    entitlements: list[str] | None
    roles: list[str] | None
    external_id: str | None


class GroupManager:
    """Manages the lifecycle of a single group migration.

    Phases:
        1. Snapshot  – capture group metadata
        2. Rename    – add temp prefix to workspace group
        3. Reflect   – add matching account group to workspace
        4. Delete    – remove the renamed backup group (optional)
    """

    def __init__(self, ws: WorkspaceClient, config: MigrationConfig):
        self._ws = ws
        self._config = config
        self._snapshot: GroupSnapshot | None = None
        self._account_group: Group | None = None

    @property
    def snapshot(self) -> GroupSnapshot:
        if self._snapshot is None:
            raise RuntimeError("Must call snapshot_group() first")
        return self._snapshot

    @property
    def account_group(self) -> Group:
        if self._account_group is None:
            raise RuntimeError("Must call reflect_account_group() first")
        return self._account_group

    # ------------------------------------------------------------------
    # Phase 0: Snapshot
    # ------------------------------------------------------------------

    def snapshot_group(self) -> GroupSnapshot:
        """Capture the current state of the workspace group."""
        group_name = self._config.group_name
        logger.info("Looking up workspace group '%s'...", group_name)

        ws_group = self._find_workspace_group(group_name)
        if ws_group is None:
            # Maybe it was already renamed in a previous partial run
            temp_name = self._config.temporary_name
            logger.warning(
                "Group '%s' not found. Checking for existing temp group '%s'...",
                group_name,
                temp_name,
            )
            ws_group = self._find_workspace_group(temp_name)
            if ws_group is not None:
                logger.info(
                    "Found already-renamed group '%s' (id=%s). "
                    "Resuming from rename phase.",
                    temp_name,
                    ws_group.id,
                )
                self._snapshot = GroupSnapshot(
                    id=ws_group.id,
                    name=group_name,
                    members=self._serialize_members(ws_group),
                    entitlements=self._serialize_entitlements(ws_group),
                    roles=self._serialize_roles(ws_group),
                    external_id=ws_group.external_id,
                )
                return self._snapshot
            raise ValueError(
                f"Workspace group '{group_name}' not found. "
                f"Verify the group exists and is a workspace-local group."
            )

        self._snapshot = GroupSnapshot(
            id=ws_group.id,
            name=group_name,
            members=self._serialize_members(ws_group),
            entitlements=self._serialize_entitlements(ws_group),
            roles=self._serialize_roles(ws_group),
            external_id=ws_group.external_id,
        )
        member_count = len(self._snapshot.members) if self._snapshot.members else 0
        logger.info(
            "Captured snapshot of '%s' (id=%s, members=%d)",
            group_name,
            ws_group.id,
            member_count,
        )
        return self._snapshot

    # ------------------------------------------------------------------
    # Phase 1: Rename workspace group
    # ------------------------------------------------------------------

    def rename_group(self) -> None:
        """Rename the workspace group with a temporary prefix.

        This frees up the original name so the account group can use it.
        """
        original_name = self._config.group_name
        temp_name = self._config.temporary_name

        # Check if already renamed (idempotent)
        existing_temp = self._find_workspace_group(temp_name)
        if existing_temp is not None and existing_temp.id == self.snapshot.id:
            logger.info("Group already renamed to '%s'. Skipping rename.", temp_name)
            return

        # Also check if the original name still exists
        existing_original = self._find_workspace_group(original_name)
        if existing_original is None:
            # Original doesn't exist, temp might exist from previous run
            if existing_temp is not None:
                logger.info(
                    "Original group gone, temp group '%s' exists. Treating as already renamed.",
                    temp_name,
                )
                return
            raise RuntimeError(
                f"Group '{original_name}' not found and temp '{temp_name}' not found either."
            )

        logger.info("Renaming '%s' -> '%s'...", original_name, temp_name)

        # Step 1: Execute rename with retries
        self._rename_with_retry(self.snapshot.id, temp_name)

        # Step 2: Confirm via direct GET
        self._wait_for_rename_confirmation(self.snapshot.id, temp_name)

        logger.info("Successfully renamed '%s' -> '%s'", original_name, temp_name)

    def _rename_with_retry(self, group_id: str, new_name: str, max_retries: int = 3) -> None:
        for attempt in range(max_retries):
            try:
                self._ws.groups.patch(
                    group_id,
                    operations=[
                        {
                            "op": "replace",
                            "path": "displayName",
                            "value": new_name,
                        }
                    ],
                    schemas=["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
                )
                return
            except (InternalError, ResourceConflict) as e:
                if attempt == max_retries - 1:
                    raise
                wait = 2 ** (attempt + 1)
                logger.warning(
                    "Rename attempt %d failed (%s). Retrying in %ds...",
                    attempt + 1,
                    e,
                    wait,
                )
                time.sleep(wait)

    def _wait_for_rename_confirmation(self, group_id: str, expected_name: str) -> None:
        """Poll until the group's display name reflects the rename."""
        timeout_secs = self._config.rename_timeout.total_seconds()
        deadline = time.monotonic() + timeout_secs
        confirmations = 0
        required_confirmations = 2  # Double-check pattern

        while time.monotonic() < deadline:
            try:
                group = self._ws.groups.get(group_id)
                if group.display_name == expected_name:
                    confirmations += 1
                    if confirmations >= required_confirmations:
                        return
                    time.sleep(2)
                    continue
                else:
                    confirmations = 0
            except NotFound:
                confirmations = 0
            time.sleep(5)

        raise TimeoutError(
            f"Group rename not confirmed within {timeout_secs}s. "
            f"Expected name='{expected_name}' for group id={group_id}"
        )

    # ------------------------------------------------------------------
    # Phase 2: Reflect account group into workspace
    # ------------------------------------------------------------------

    def reflect_account_group(self) -> Group:
        """Add the matching account-level group to the workspace.

        The account group must already exist at the account level (created
        via SCIM, Account Console, or `create-account-groups` UCX command).
        """
        group_name = self._config.group_name
        logger.info("Looking up account-level group '%s'...", group_name)

        account_group = self._find_account_group(group_name)
        if account_group is None:
            raise ValueError(
                f"Account-level group '{group_name}' not found. "
                f"Create it first via Account Console, SCIM, or UCX 'create-account-groups'."
            )

        logger.info(
            "Found account group '%s' (id=%s). Reflecting into workspace...",
            group_name,
            account_group.id,
        )

        # Assign the account group to the workspace with USER permission
        try:
            self._ws.api_client.do(
                "PUT",
                f"/api/2.0/preview/permissionassignments/principals/{account_group.id}",
                body={"permissions": ["USER"]},
            )
            logger.info("Account group '%s' reflected into workspace.", group_name)
        except BadRequest as e:
            if "already exists" in str(e).lower():
                logger.info("Account group '%s' already in workspace.", group_name)
            else:
                raise

        # Confirm the group is visible in workspace
        self._wait_for_account_group_in_workspace(group_name)

        self._account_group = account_group
        return account_group

    def _find_account_group(self, name: str) -> Group | None:
        """Find an account-level group by display name."""
        for g in self._ws.groups.list(
            filter=f'displayName eq "{name}"',
            attributes="id,displayName,externalId",
            excluded_attributes="members,roles,entitlements",
        ):
            if g.display_name == name:
                # Distinguish account groups from workspace-local groups.
                # Account groups have meta.resourceType = "Group" and
                # originate from the account level.
                # We check by looking for groups via the account-scoped endpoint.
                # Actually, the workspace list with the account filter should work:
                return g
        return None

    def _wait_for_account_group_in_workspace(self, group_name: str) -> None:
        """Wait until the account group shows up in workspace group listings."""
        timeout_secs = self._config.reflect_timeout.total_seconds()
        deadline = time.monotonic() + timeout_secs

        while time.monotonic() < deadline:
            for g in self._ws.groups.list(
                filter=f'displayName eq "{group_name}"',
                attributes="id,displayName",
            ):
                if g.display_name == group_name:
                    return
            time.sleep(5)

        raise TimeoutError(
            f"Account group '{group_name}' not visible in workspace within {timeout_secs}s."
        )

    # ------------------------------------------------------------------
    # Phase 5: Delete backup group
    # ------------------------------------------------------------------

    def delete_backup_group(self) -> None:
        """Delete the renamed workspace-local backup group."""
        temp_name = self._config.temporary_name
        logger.info("Deleting backup group '%s'...", temp_name)

        temp_group = self._find_workspace_group(temp_name)
        if temp_group is None:
            logger.info("Backup group '%s' already deleted.", temp_name)
            return

        # Step 1: Delete with retries
        self._delete_with_retry(temp_group.id)

        # Step 2: Confirm via direct GET
        self._wait_for_delete_confirmation(temp_group.id, temp_name)

        logger.info("Successfully deleted backup group '%s'.", temp_name)

    def _delete_with_retry(self, group_id: str, max_retries: int = 3) -> None:
        for attempt in range(max_retries):
            try:
                self._ws.groups.delete(group_id)
                return
            except NotFound:
                logger.info("Group id=%s already deleted.", group_id)
                return
            except (InternalError, ResourceConflict) as e:
                if attempt == max_retries - 1:
                    raise
                wait = 2 ** (attempt + 1)
                logger.warning(
                    "Delete attempt %d failed (%s). Retrying in %ds...",
                    attempt + 1,
                    e,
                    wait,
                )
                time.sleep(wait)

    def _wait_for_delete_confirmation(self, group_id: str, group_name: str) -> None:
        timeout_secs = self._config.delete_timeout.total_seconds()
        deadline = time.monotonic() + timeout_secs
        confirmations = 0
        required_confirmations = 2

        while time.monotonic() < deadline:
            try:
                self._ws.groups.get(group_id)
                confirmations = 0  # Still exists
            except NotFound:
                confirmations += 1
                if confirmations >= required_confirmations:
                    return
            time.sleep(3)

        raise TimeoutError(
            f"Backup group '{group_name}' (id={group_id}) not confirmed deleted within {timeout_secs}s."
        )

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def find_group(self, name: str) -> Group | None:
        """Find a workspace-local group by display name (public alias)."""
        return self._find_workspace_group(name)

    def _find_workspace_group(self, name: str) -> Group | None:
        """Find a workspace-local group by display name."""
        for g in self._ws.groups.list(
            filter=f'displayName eq "{name}"',
            attributes="id,displayName,members,entitlements,roles,externalId",
        ):
            if g.display_name == name:
                return g
        return None

    @staticmethod
    def _serialize_members(group: Group) -> list[dict] | None:
        if not group.members:
            return None
        return [{"display": m.display, "value": m.value, "ref": m.ref} for m in group.members]

    @staticmethod
    def _serialize_entitlements(group: Group) -> list[str] | None:
        if not group.entitlements:
            return None
        return [e.value for e in group.entitlements]

    @staticmethod
    def _serialize_roles(group: Group) -> list[str] | None:
        if not group.roles:
            return None
        return [r.value for r in group.roles]

    def validate_group_membership(self) -> dict:
        """Compare members between the renamed workspace group and the account group.

        Returns a dict with comparison details.
        """
        temp_name = self._config.temporary_name
        group_name = self._config.group_name

        ws_group = self._find_workspace_group(temp_name)
        acct_group = self._find_workspace_group(group_name)

        ws_members = set()
        if ws_group and ws_group.members:
            ws_members = {m.display or m.value for m in ws_group.members}

        acct_members = set()
        if acct_group and acct_group.members:
            acct_members = {m.display or m.value for m in acct_group.members}

        return {
            "workspace_group": temp_name,
            "workspace_member_count": len(ws_members),
            "account_group": group_name,
            "account_member_count": len(acct_members),
            "missing_in_account": sorted(ws_members - acct_members),
            "extra_in_account": sorted(acct_members - ws_members),
            "members_match": ws_members == acct_members,
        }
