"""Permission crawling and application for single-group migration.

Supports two modes:
  1. Modern: Uses Databricks permission_migration API (ws.permission_migration.migrate_permissions)
  2. Legacy: Manually crawls permissions and re-applies them to the account group

The modern API is recommended and handles most permission types automatically.
The legacy approach covers edge cases like Table ACLs and secret scopes that
the modern API may not handle.
"""

import logging
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, PermissionDenied
from databricks.sdk.service.iam import (
    AccessControlRequest,
    PermissionLevel,
)

from config import MigrationConfig

logger = logging.getLogger(__name__)

# Object types supported by the generic permissions API
GENERIC_PERMISSION_OBJECT_TYPES = [
    "clusters",
    "cluster-policies",
    "instance-pools",
    "sql/warehouses",
    "jobs",
    "pipelines",
    "experiments",
    "registered-models",
    "serving-endpoints",
    "directories",
    "notebooks",
    "repos",
    "files",
    "authorization/tokens",
    "authorization/passwords",
]


@dataclass
class PermissionRecord:
    """A single permission entry for a workspace object."""

    object_type: str
    object_id: str
    permission: str  # e.g., "CAN_MANAGE", "CAN_READ", etc.
    group_name: str
    raw_acl: dict | None = None


@dataclass
class PermissionReport:
    """Summary of permission crawl results."""

    total_objects_scanned: int = 0
    permissions_found: int = 0
    permissions_applied: int = 0
    permissions_failed: int = 0
    errors: list[str] = field(default_factory=list)
    details: list[PermissionRecord] = field(default_factory=list)


class PermissionManager:
    """Crawl and migrate permissions for a single group."""

    def __init__(self, ws: WorkspaceClient, config: MigrationConfig):
        self._ws = ws
        self._config = config

    # ------------------------------------------------------------------
    # Modern API: permission_migration.migrate_permissions
    # ------------------------------------------------------------------

    def apply_permissions_via_api(self, workspace_group_id: str, account_group_id: str) -> int:
        """Use the Databricks permission migration API to copy permissions.

        This is the recommended approach. It handles most permission types
        in a single API call with server-side pagination.

        Args:
            workspace_group_id: ID of the renamed workspace group (source)
            account_group_id: ID of the account group (destination)

        Returns:
            Number of permissions migrated
        """
        logger.info(
            "Migrating permissions via API: workspace_group=%s -> account_group=%s",
            workspace_group_id,
            account_group_id,
        )

        total_migrated = 0
        batch_size = self._config.permission_batch_size
        page_token = None

        while True:
            # The permission migration API copies permissions from source to dest
            response = self._ws.api_client.do(
                "POST",
                "/api/2.0/permissionmigration",
                body={
                    "workspace_id": self._get_workspace_id(),
                    "from_workspace_group_name": self._config.temporary_name,
                    "to_account_group_name": self._config.group_name,
                    "size": batch_size,
                    **({"page_token": page_token} if page_token else {}),
                },
            )

            count = response.get("permissions_migrated", 0)
            total_migrated += count
            page_token = response.get("next_page_token")

            logger.info("Batch migrated %d permissions (total: %d)", count, total_migrated)

            if not page_token or count == 0:
                break

        logger.info("Permission migration API: %d total permissions migrated", total_migrated)
        return total_migrated

    # ------------------------------------------------------------------
    # Legacy: Manual permission crawl and apply
    # ------------------------------------------------------------------

    def crawl_permissions(self, group_name: str) -> PermissionReport:
        """Crawl all workspace objects and find permissions for the given group.

        This is the legacy/fallback approach. Use apply_permissions_via_api() when possible.
        """
        report = PermissionReport()
        logger.info("Crawling permissions for group '%s'...", group_name)

        # Collect object IDs for each type
        object_tasks = self._collect_object_tasks()

        # Crawl permissions in parallel
        with ThreadPoolExecutor(max_workers=8) as executor:
            futures = {}
            for object_type, object_ids in object_tasks.items():
                for object_id in object_ids:
                    future = executor.submit(
                        self._crawl_single_object, object_type, object_id, group_name
                    )
                    futures[future] = (object_type, object_id)

            for future in as_completed(futures):
                object_type, object_id = futures[future]
                report.total_objects_scanned += 1
                try:
                    records = future.result()
                    report.details.extend(records)
                    report.permissions_found += len(records)
                except Exception as e:
                    error_msg = f"Error crawling {object_type}/{object_id}: {e}"
                    logger.warning(error_msg)
                    report.errors.append(error_msg)

        logger.info(
            "Crawled %d objects, found %d permissions for group '%s'",
            report.total_objects_scanned,
            report.permissions_found,
            group_name,
        )
        return report

    def apply_permissions(
        self,
        report: PermissionReport,
        source_group: str,
        target_group: str,
    ) -> PermissionReport:
        """Apply crawled permissions from source_group to target_group.

        For each permission found on the source group, adds the same permission
        for the target group on the same object.
        """
        logger.info(
            "Applying %d permissions from '%s' to '%s'...",
            report.permissions_found,
            source_group,
            target_group,
        )

        # Group permissions by (object_type, object_id) for batching
        by_object: dict[tuple[str, str], list[PermissionRecord]] = defaultdict(list)
        for record in report.details:
            by_object[(record.object_type, record.object_id)].append(record)

        applied = 0
        failed = 0

        for (object_type, object_id), records in by_object.items():
            try:
                acl_requests = []
                for record in records:
                    acl_requests.append(
                        AccessControlRequest(
                            group_name=target_group,
                            permission_level=PermissionLevel(record.permission),
                        )
                    )

                self._ws.permissions.update(
                    object_type,
                    object_id,
                    access_control_list=acl_requests,
                )
                applied += len(records)
                logger.debug(
                    "Applied %d permissions on %s/%s",
                    len(records),
                    object_type,
                    object_id,
                )
            except Exception as e:
                failed += len(records)
                error_msg = f"Failed to apply permissions on {object_type}/{object_id}: {e}"
                logger.warning(error_msg)
                report.errors.append(error_msg)

        report.permissions_applied = applied
        report.permissions_failed = failed

        logger.info(
            "Permission application complete: %d applied, %d failed",
            applied,
            failed,
        )
        return report

    def verify_permissions(self, group_name: str, expected: PermissionReport) -> PermissionReport:
        """Verify that the target group has the expected permissions."""
        logger.info("Verifying permissions for group '%s'...", group_name)
        actual = self.crawl_permissions(group_name)

        expected_set = {
            (r.object_type, r.object_id, r.permission) for r in expected.details
        }
        actual_set = {
            (r.object_type, r.object_id, r.permission) for r in actual.details
        }

        missing = expected_set - actual_set
        if missing:
            for obj_type, obj_id, perm in sorted(missing):
                msg = f"MISSING: {obj_type}/{obj_id} -> {perm}"
                logger.warning(msg)
                actual.errors.append(msg)
            logger.warning(
                "Verification found %d missing permissions out of %d expected",
                len(missing),
                len(expected_set),
            )
        else:
            logger.info(
                "All %d permissions verified on group '%s'",
                len(expected_set),
                group_name,
            )

        return actual

    # ------------------------------------------------------------------
    # Secret scope permissions (not covered by generic API)
    # ------------------------------------------------------------------

    def crawl_secret_scope_permissions(self, group_name: str) -> list[dict]:
        """Crawl secret scope ACLs for the given group."""
        results = []
        try:
            scopes = list(self._ws.secrets.list_scopes())
        except Exception as e:
            logger.warning("Cannot list secret scopes: %s", e)
            return results

        for scope in scopes:
            try:
                acls = self._ws.secrets.list_acls(scope.name)
                for acl in acls:
                    if acl.principal == group_name:
                        results.append({
                            "scope": scope.name,
                            "principal": acl.principal,
                            "permission": acl.permission.value if acl.permission else None,
                        })
            except (NotFound, PermissionDenied):
                continue

        logger.info("Found %d secret scope permissions for '%s'", len(results), group_name)
        return results

    def apply_secret_scope_permissions(
        self, permissions: list[dict], target_group: str
    ) -> tuple[int, int]:
        """Apply secret scope ACLs to the target group."""
        applied = 0
        failed = 0
        for perm in permissions:
            try:
                from databricks.sdk.service.workspace import AclPermission

                self._ws.secrets.put_acl(
                    scope=perm["scope"],
                    principal=target_group,
                    permission=AclPermission(perm["permission"]),
                )
                applied += 1
            except Exception as e:
                logger.warning(
                    "Failed to apply secret ACL on scope '%s': %s", perm["scope"], e
                )
                failed += 1
        return applied, failed

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get_workspace_id(self) -> int:
        """Get the current workspace ID."""
        # The workspace ID can be extracted from the host URL or via the API
        try:
            status = self._ws.api_client.do("GET", "/api/2.0/preview/scim/v2/Me")
            # Workspace ID is typically available via the config
            workspace_id = self._ws.config.host.split("//")[1].split(".")[0]
            # Try to get it from the workspace status endpoint
            response = self._ws.api_client.do("GET", "/api/2.0/workspace/get-status", body={"path": "/"})
        except Exception:
            pass

        # Use the get_workspace_id from the workspace client if available
        try:
            return self._ws.get_workspace_id()
        except Exception:
            pass

        # Fallback: extract from host
        host = self._ws.config.host or ""
        # e.g., https://adb-1234567890123456.7.azuredatabricks.net
        # or https://dbc-abc12345-6789.cloud.databricks.com
        import re

        match = re.search(r"adb-(\d+)", host) or re.search(r"(\d{10,})", host)
        if match:
            return int(match.group(1))

        raise RuntimeError(
            "Cannot determine workspace ID. Set DATABRICKS_HOST or provide --host."
        )

    def _collect_object_tasks(self) -> dict[str, list[str]]:
        """Collect object IDs for each permission-bearing object type."""
        tasks: dict[str, list[str]] = defaultdict(list)

        # Clusters
        try:
            for c in self._ws.clusters.list():
                tasks["clusters"].append(c.cluster_id)
        except Exception as e:
            logger.debug("Cannot list clusters: %s", e)

        # Cluster policies
        try:
            for p in self._ws.cluster_policies.list():
                tasks["cluster-policies"].append(p.policy_id)
        except Exception as e:
            logger.debug("Cannot list cluster policies: %s", e)

        # Instance pools
        try:
            for p in self._ws.instance_pools.list():
                tasks["instance-pools"].append(p.instance_pool_id)
        except Exception as e:
            logger.debug("Cannot list instance pools: %s", e)

        # SQL Warehouses
        try:
            for w in self._ws.warehouses.list():
                tasks["sql/warehouses"].append(w.id)
        except Exception as e:
            logger.debug("Cannot list warehouses: %s", e)

        # Jobs
        try:
            for j in self._ws.jobs.list():
                tasks["jobs"].append(str(j.job_id))
        except Exception as e:
            logger.debug("Cannot list jobs: %s", e)

        # Pipelines (DLT)
        try:
            for p in self._ws.pipelines.list_pipelines():
                tasks["pipelines"].append(p.pipeline_id)
        except Exception as e:
            logger.debug("Cannot list pipelines: %s", e)

        # MLflow Experiments
        try:
            for exp in self._ws.experiments.list_experiments():
                tasks["experiments"].append(exp.experiment_id)
        except Exception as e:
            logger.debug("Cannot list experiments: %s", e)

        # Registered Models (MLflow)
        try:
            resp = self._ws.api_client.do("GET", "/api/2.0/mlflow/registered-models/list")
            for m in resp.get("registered_models", []):
                model_id = m.get("name", "")
                if model_id:
                    tasks["registered-models"].append(model_id)
        except Exception as e:
            logger.debug("Cannot list registered models: %s", e)

        # Serving Endpoints (skip system/Foundation Model API endpoints)
        try:
            for ep in self._ws.serving_endpoints.list():
                if ep.creator == "System user":
                    continue
                if ep.id:
                    tasks["serving-endpoints"].append(ep.id)
        except Exception as e:
            logger.debug("Cannot list serving endpoints: %s", e)

        # Workspace objects (directories, notebooks, files, repos)
        self._collect_workspace_objects(tasks)

        total = sum(len(v) for v in tasks.values())
        logger.info("Collected %d objects across %d types to scan", total, len(tasks))
        return tasks

    # Map workspace ObjectType -> permissions API object type
    _WORKSPACE_TYPE_MAP: dict[str, str] = {}  # populated at class level below

    def _collect_workspace_objects(self, tasks: dict[str, list[str]]) -> None:
        """Collect workspace objects (directories, notebooks, files, repos).

        In deep-scan mode, recursively walks the entire workspace tree.
        Otherwise, only scans top-level directories.
        """
        from databricks.sdk.service.workspace import ObjectType

        type_map = {
            ObjectType.DIRECTORY: "directories",
            ObjectType.NOTEBOOK: "notebooks",
            ObjectType.FILE: "files",
            ObjectType.REPO: "repos",
        }

        deep = self._config.deep_scan

        if not deep:
            # Shallow: top-level directories only
            try:
                for obj in self._ws.workspace.list("/", recursive=False):
                    if obj.object_id and obj.object_type == ObjectType.DIRECTORY:
                        tasks["directories"].append(str(obj.object_id))
            except Exception as e:
                logger.debug("Cannot list workspace root: %s", e)
            return

        # Deep scan: walk the full workspace tree
        logger.info("Deep-scanning workspace objects (this may take a while)...")
        count = 0

        def _walk(path: str) -> None:
            nonlocal count
            try:
                for obj in self._ws.workspace.list(path, recursive=False):
                    if not obj.object_id:
                        continue
                    perm_type = type_map.get(obj.object_type)
                    if perm_type:
                        tasks[perm_type].append(str(obj.object_id))
                        count += 1
                        if count % 500 == 0:
                            logger.info("  ...scanned %d workspace objects so far", count)
                    # Recurse into directories and repos
                    if obj.object_type in (ObjectType.DIRECTORY, ObjectType.REPO) and obj.path:
                        _walk(obj.path)
            except Exception as e:
                logger.debug("Cannot list workspace path '%s': %s", path, e)

        _walk("/")
        logger.info("Deep scan found %d workspace objects", count)

    def _crawl_single_object(
        self, object_type: str, object_id: str, group_name: str
    ) -> list[PermissionRecord]:
        """Get permissions for a single object and filter for the target group."""
        records = []
        try:
            perms = self._ws.permissions.get(object_type, object_id)
            if perms.access_control_list:
                for acl in perms.access_control_list:
                    if acl.group_name == group_name:
                        for perm in acl.all_permissions or []:
                            if perm.permission_level:
                                records.append(
                                    PermissionRecord(
                                        object_type=object_type,
                                        object_id=object_id,
                                        permission=perm.permission_level.value,
                                        group_name=group_name,
                                    )
                                )
        except (NotFound, PermissionDenied):
            pass
        return records
