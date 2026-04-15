# Databricks notebook source
# MAGIC %md
# MAGIC # Single Group Migration: Workspace -> Account Level
# MAGIC
# MAGIC This notebook migrates a single workspace-local group to an account-level group,
# MAGIC preserving all permissions. It follows the same phased approach as UCX's group
# MAGIC migration workflow but targeted at a single group.
# MAGIC
# MAGIC ## Prerequisites
# MAGIC - A Unity Catalog metastore must be attached to this workspace
# MAGIC - The matching account-level group must already exist
# MAGIC   (create via Account Console, SCIM, or UCX `create-account-groups`)
# MAGIC - You must have workspace admin privileges
# MAGIC
# MAGIC ## Phases
# MAGIC 1. **Snapshot** - Capture group metadata and permissions
# MAGIC 2. **Rename** - Rename workspace group with temp prefix
# MAGIC 3. **Reflect** - Add account-level group to workspace
# MAGIC 4. **Migrate** - Copy all permissions to the account group
# MAGIC 5. **Validate** - Verify permissions and membership
# MAGIC 6. **Cleanup** - Delete the backup group (optional)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

# The workspace-local group name to migrate
dbutils.widgets.text("group_name", "", "Group Name")

# Prefix for the temporary renamed group
dbutils.widgets.text("renamed_prefix", "db-temp-", "Rename Prefix")

# Permission migration approach
dbutils.widgets.dropdown(
    "permission_mode", "modern_api",
    ["modern_api", "legacy_crawl"],
    "Permission Mode"
)

# Whether to delete backup after migration
dbutils.widgets.dropdown("delete_backup", "no", ["yes", "no"], "Delete Backup Group")

# Deep scan: recursively scan all workspace objects
dbutils.widgets.dropdown("deep_scan", "no", ["yes", "no"], "Deep Scan Workspace")

# COMMAND ----------

GROUP_NAME = dbutils.widgets.get("group_name").strip()
RENAMED_PREFIX = dbutils.widgets.get("renamed_prefix").strip()
PERMISSION_MODE = dbutils.widgets.get("permission_mode")
DELETE_BACKUP = dbutils.widgets.get("delete_backup") == "yes"
DEEP_SCAN = dbutils.widgets.get("deep_scan") == "yes"
TEMP_NAME = f"{RENAMED_PREFIX}{GROUP_NAME}"

assert GROUP_NAME, "Please provide a group name in the widget above."

print(f"Group to migrate:    {GROUP_NAME}")
print(f"Temporary name:      {TEMP_NAME}")
print(f"Permission mode:     {PERMISSION_MODE}")
print(f"Deep scan:           {DEEP_SCAN}")
print(f"Delete backup:       {DELETE_BACKUP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

import time
import logging
import json
import re
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, InternalError, NotFound, ResourceConflict, PermissionDenied
from databricks.sdk.service.iam import AccessControlRequest, PermissionLevel

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("group_migration")

ws = WorkspaceClient()
print(f"Connected to: {ws.config.host}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 0: Pre-flight Checks

# COMMAND ----------

# Verify metastore is attached
try:
    metastore = ws.metastores.summary()
    print(f"[OK] Metastore attached: {metastore.name} (id={metastore.metastore_id})")
except Exception as e:
    raise RuntimeError(
        f"No metastore attached: {e}\n"
        "Attach a Unity Catalog metastore before migrating groups."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 1: Snapshot Workspace Group

# COMMAND ----------

def find_group(name):
    """Find a group by display name."""
    for g in ws.groups.list(
        filter=f'displayName eq "{name}"',
        attributes="id,displayName,members,entitlements,roles,externalId",
    ):
        if g.display_name == name:
            return g
    return None


# Look for the group (or its already-renamed version)
ws_group = find_group(GROUP_NAME)
already_renamed = False

if ws_group is None:
    ws_group = find_group(TEMP_NAME)
    if ws_group is not None:
        already_renamed = True
        print(f"[WARN] Group already renamed to '{TEMP_NAME}'. Resuming migration.")
    else:
        raise ValueError(
            f"Group '{GROUP_NAME}' not found. "
            f"Verify it exists and is a workspace-local group."
        )

group_id = ws_group.id
members = [{"display": m.display, "value": m.value} for m in (ws_group.members or [])]
entitlements = [e.value for e in (ws_group.entitlements or [])]
member_count = len(members)

print(f"[OK] Group: {GROUP_NAME} (id={group_id})")
print(f"[OK] Members: {member_count}")
print(f"[OK] Entitlements: {entitlements or 'none'}")
if ws_group.external_id:
    print(f"[OK] External ID: {ws_group.external_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Crawl Current Permissions

# COMMAND ----------

def crawl_permissions(group_name, deep_scan=False):
    """Crawl all workspace objects for permissions belonging to the given group."""
    permissions_found = []
    objects_scanned = 0

    # Collect objects to scan
    object_tasks = defaultdict(list)

    # Clusters
    try:
        for c in ws.clusters.list():
            object_tasks["clusters"].append(c.cluster_id)
    except Exception:
        pass

    # Cluster policies
    try:
        for p in ws.cluster_policies.list():
            object_tasks["cluster-policies"].append(p.policy_id)
    except Exception:
        pass

    # Instance pools
    try:
        for p in ws.instance_pools.list():
            object_tasks["instance-pools"].append(p.instance_pool_id)
    except Exception:
        pass

    # SQL Warehouses
    try:
        for w in ws.warehouses.list():
            object_tasks["sql/warehouses"].append(w.id)
    except Exception:
        pass

    # Jobs
    try:
        for j in ws.jobs.list():
            object_tasks["jobs"].append(str(j.job_id))
    except Exception:
        pass

    # Pipelines
    try:
        for p in ws.pipelines.list_pipelines():
            object_tasks["pipelines"].append(p.pipeline_id)
    except Exception:
        pass

    # MLflow Experiments
    try:
        for exp in ws.experiments.list_experiments():
            object_tasks["experiments"].append(exp.experiment_id)
    except Exception:
        pass

    # Serving endpoints (skip system/Foundation Model API endpoints)
    try:
        for ep in ws.serving_endpoints.list():
            if ep.creator == "System user":
                continue
            if ep.id:
                object_tasks["serving-endpoints"].append(ep.id)
    except Exception:
        pass

    # Workspace objects (directories, notebooks, files, repos)
    from databricks.sdk.service.workspace import ObjectType

    ws_type_map = {
        ObjectType.DIRECTORY: "directories",
        ObjectType.NOTEBOOK: "notebooks",
        ObjectType.FILE: "files",
        ObjectType.REPO: "repos",
    }

    if deep_scan:
        print("Deep-scanning workspace objects (this may take a while)...")
        ws_count = 0

        def _walk(path):
            nonlocal ws_count
            try:
                for obj in ws.workspace.list(path, recursive=False):
                    if not obj.object_id:
                        continue
                    perm_type = ws_type_map.get(obj.object_type)
                    if perm_type:
                        object_tasks[perm_type].append(str(obj.object_id))
                        ws_count += 1
                        if ws_count % 500 == 0:
                            print(f"  ...scanned {ws_count} workspace objects so far")
                    if obj.object_type in (ObjectType.DIRECTORY, ObjectType.REPO) and obj.path:
                        _walk(obj.path)
            except Exception:
                pass

        _walk("/")
        print(f"Deep scan found {ws_count} workspace objects")
    else:
        try:
            for obj in ws.workspace.list("/", recursive=False):
                if obj.object_id and obj.object_type == ObjectType.DIRECTORY:
                    object_tasks["directories"].append(str(obj.object_id))
        except Exception:
            pass

    total_objects = sum(len(v) for v in object_tasks.values())
    print(f"Scanning {total_objects} objects across {len(object_tasks)} types...")

    def scan_object(object_type, object_id):
        results = []
        try:
            perms = ws.permissions.get(object_type, object_id)
            if perms.access_control_list:
                for acl in perms.access_control_list:
                    if acl.group_name == group_name:
                        for p in (acl.all_permissions or []):
                            if p.permission_level:
                                results.append({
                                    "object_type": object_type,
                                    "object_id": object_id,
                                    "permission": p.permission_level.value,
                                })
        except (NotFound, PermissionDenied):
            pass
        return results

    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = {}
        for obj_type, obj_ids in object_tasks.items():
            for obj_id in obj_ids:
                f = executor.submit(scan_object, obj_type, obj_id)
                futures[f] = (obj_type, obj_id)

        for future in as_completed(futures):
            objects_scanned += 1
            try:
                results = future.result()
                permissions_found.extend(results)
            except Exception as e:
                logger.debug("Error scanning %s: %s", futures[future], e)

    return permissions_found, objects_scanned


# Crawl permissions on the current name (might be temp if already renamed)
scan_name = TEMP_NAME if already_renamed else GROUP_NAME
permission_records, total_scanned = crawl_permissions(scan_name, deep_scan=DEEP_SCAN)
print(f"\n[OK] Scanned {total_scanned} objects")
print(f"[OK] Found {len(permission_records)} permissions")

# Summary by type
if permission_records:
    by_type = defaultdict(int)
    for rec in permission_records:
        by_type[rec["object_type"]] += 1
    print("\nPermission breakdown:")
    for obj_type, count in sorted(by_type.items()):
        print(f"  {obj_type}: {count}")

# COMMAND ----------

# Crawl secret scope permissions
secret_perms = []
try:
    scopes = list(ws.secrets.list_scopes())
    for scope in scopes:
        try:
            acls = ws.secrets.list_acls(scope.name)
            for acl in acls:
                if acl.principal == scan_name:
                    secret_perms.append({
                        "scope": scope.name,
                        "principal": acl.principal,
                        "permission": acl.permission.value if acl.permission else None,
                    })
        except (NotFound, PermissionDenied):
            continue
except Exception as e:
    print(f"[WARN] Cannot list secret scopes: {e}")

if secret_perms:
    print(f"[OK] Found {len(secret_perms)} secret scope permissions")
else:
    print("[OK] No secret scope permissions found")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 2: Rename Workspace Group

# COMMAND ----------

if already_renamed:
    print(f"[OK] Group already renamed to '{TEMP_NAME}'. Skipping.")
else:
    print(f"Renaming '{GROUP_NAME}' -> '{TEMP_NAME}'...")

    # Rename with retry
    for attempt in range(3):
        try:
            ws.groups.patch(
                group_id,
                operations=[{
                    "op": "replace",
                    "path": "displayName",
                    "value": TEMP_NAME,
                }],
                schemas=["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
            )
            break
        except (InternalError, ResourceConflict) as e:
            if attempt == 2:
                raise
            wait = 2 ** (attempt + 1)
            print(f"[WARN] Attempt {attempt+1} failed ({e}). Retrying in {wait}s...")
            time.sleep(wait)

    # Confirm rename (double-check pattern for eventual consistency)
    confirmations = 0
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline and confirmations < 2:
        try:
            g = ws.groups.get(group_id)
            if g.display_name == TEMP_NAME:
                confirmations += 1
                if confirmations < 2:
                    time.sleep(2)
            else:
                confirmations = 0
                time.sleep(5)
        except NotFound:
            confirmations = 0
            time.sleep(5)

    if confirmations >= 2:
        print(f"[OK] Renamed to '{TEMP_NAME}'")
    else:
        raise TimeoutError(f"Rename not confirmed within 90s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 3: Reflect Account Group into Workspace

# COMMAND ----------

# Find the account-level group
account_group = None
for g in ws.groups.list(
    filter=f'displayName eq "{GROUP_NAME}"',
    attributes="id,displayName,externalId",
    excluded_attributes="members,roles,entitlements",
):
    if g.display_name == GROUP_NAME:
        account_group = g
        break

if account_group is None:
    raise ValueError(
        f"Account-level group '{GROUP_NAME}' not found.\n"
        "Create it first via Account Console, SCIM, or UCX 'create-account-groups'."
    )

print(f"[OK] Found account group: {GROUP_NAME} (id={account_group.id})")

# Add account group to workspace
try:
    ws.api_client.do(
        "PUT",
        f"/api/2.0/preview/permissionassignments/principals/{account_group.id}",
        body={"permissions": ["USER"]},
    )
    print(f"[OK] Account group reflected into workspace")
except BadRequest as e:
    if "already exists" in str(e).lower():
        print(f"[OK] Account group already in workspace")
    else:
        raise

# Wait for visibility
deadline = time.monotonic() + 90
found = False
while time.monotonic() < deadline:
    for g in ws.groups.list(
        filter=f'displayName eq "{GROUP_NAME}"',
        attributes="id,displayName",
    ):
        if g.display_name == GROUP_NAME:
            found = True
            break
    if found:
        break
    time.sleep(5)

if found:
    print(f"[OK] Account group '{GROUP_NAME}' visible in workspace")
else:
    raise TimeoutError(f"Account group not visible within 90s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 4: Migrate Permissions

# COMMAND ----------

if PERMISSION_MODE == "modern_api":
    print("Using modern permission migration API...")

    def get_workspace_id():
        try:
            return ws.get_workspace_id()
        except Exception:
            pass
        host = ws.config.host or ""
        match = re.search(r"adb-(\d+)", host) or re.search(r"(\d{10,})", host)
        if match:
            return int(match.group(1))
        raise RuntimeError("Cannot determine workspace ID")

    workspace_id = get_workspace_id()
    total_migrated = 0
    page_token = None
    batch_size = 1000

    while True:
        body = {
            "workspace_id": workspace_id,
            "from_workspace_group_name": TEMP_NAME,
            "to_account_group_name": GROUP_NAME,
            "size": batch_size,
        }
        if page_token:
            body["page_token"] = page_token

        response = ws.api_client.do("POST", "/api/2.0/permissionmigration", body=body)
        count = response.get("permissions_migrated", 0)
        total_migrated += count
        page_token = response.get("next_page_token")
        print(f"  Batch: {count} permissions (total: {total_migrated})")

        if not page_token or count == 0:
            break

    print(f"[OK] Migrated {total_migrated} permissions via API")

else:
    print("Using legacy permission crawl & apply...")
    by_object = defaultdict(list)
    for rec in permission_records:
        by_object[(rec["object_type"], rec["object_id"])].append(rec)

    applied = 0
    failed = 0
    for (obj_type, obj_id), records in by_object.items():
        try:
            acl_requests = [
                AccessControlRequest(
                    group_name=GROUP_NAME,
                    permission_level=PermissionLevel(r["permission"]),
                )
                for r in records
            ]
            ws.permissions.update(
                obj_type,
                obj_id,
                access_control_list=acl_requests,
            )
            applied += len(records)
        except Exception as e:
            failed += len(records)
            print(f"[WARN] Failed on {obj_type}/{obj_id}: {e}")

    print(f"[OK] Applied {applied} permissions, {failed} failed")

# COMMAND ----------

# Apply secret scope permissions
if secret_perms:
    from databricks.sdk.service.workspace import AclPermission

    print(f"Applying {len(secret_perms)} secret scope permissions...")
    sec_applied = 0
    sec_failed = 0
    for perm in secret_perms:
        try:
            ws.secrets.put_acl(
                scope=perm["scope"],
                principal=GROUP_NAME,
                permission=AclPermission(perm["permission"]),
            )
            sec_applied += 1
        except Exception as e:
            sec_failed += 1
            print(f"[WARN] Secret scope '{perm['scope']}': {e}")

    print(f"[OK] Secret scopes: {sec_applied} applied, {sec_failed} failed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 5: Validate Migration

# COMMAND ----------

# Validate group membership
print("Comparing group membership...")
temp_group = find_group(TEMP_NAME)
new_group = find_group(GROUP_NAME)

ws_members = set()
if temp_group and temp_group.members:
    ws_members = {m.display or m.value for m in temp_group.members}

acct_members = set()
if new_group and new_group.members:
    acct_members = {m.display or m.value for m in new_group.members}

if ws_members == acct_members:
    print(f"[OK] Membership matches: {len(acct_members)} members")
else:
    missing = ws_members - acct_members
    extra = acct_members - ws_members
    print(f"[WARN] Membership differs: workspace={len(ws_members)}, account={len(acct_members)}")
    if missing:
        print(f"  Missing in account: {sorted(missing)}")
    if extra:
        print(f"  Extra in account: {sorted(extra)}")

# COMMAND ----------

# Verify permissions on account group
print("Verifying permissions on account group...")
new_perms, new_scanned = crawl_permissions(GROUP_NAME)
print(f"[OK] Account group has {len(new_perms)} permissions")

if len(permission_records) > 0:
    coverage = (len(new_perms) / len(permission_records)) * 100
    if coverage >= 100:
        print(f"[OK] Permission coverage: {coverage:.0f}%")
    elif coverage >= 90:
        print(f"[WARN] Permission coverage: {coverage:.0f}% - some may need manual review")
    else:
        print(f"[WARN] Permission coverage: {coverage:.0f}% - review manually")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 6: Cleanup (Optional)

# COMMAND ----------

if DELETE_BACKUP:
    print(f"Deleting backup group '{TEMP_NAME}'...")
    temp_group = find_group(TEMP_NAME)
    if temp_group is None:
        print(f"[OK] Backup group already deleted")
    else:
        for attempt in range(3):
            try:
                ws.groups.delete(temp_group.id)
                break
            except NotFound:
                break
            except (InternalError, ResourceConflict) as e:
                if attempt == 2:
                    raise
                time.sleep(2 ** (attempt + 1))

        # Confirm deletion
        confirmations = 0
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline and confirmations < 2:
            try:
                ws.groups.get(temp_group.id)
                confirmations = 0
            except NotFound:
                confirmations += 1
            time.sleep(3)

        if confirmations >= 2:
            print(f"[OK] Backup group '{TEMP_NAME}' deleted")
        else:
            print(f"[WARN] Deletion not confirmed within 90s")
else:
    print(f"Backup group '{TEMP_NAME}' preserved.")
    print(f"Delete manually or re-run with delete_backup = 'yes' when ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("=" * 60)
print("  Migration Complete")
print("=" * 60)
print(f"  Group:              {GROUP_NAME}")
print(f"  Group ID:           {group_id}")
print(f"  Members:            {member_count}")
print(f"  Permissions found:  {len(permission_records)}")
print(f"  Secret scopes:      {len(secret_perms)}")
print(f"  Backup group:       {'deleted' if DELETE_BACKUP else TEMP_NAME}")
print("=" * 60)
