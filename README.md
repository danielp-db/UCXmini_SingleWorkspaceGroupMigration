# Single Group Migration: Workspace to Account Level

Migrate a single Databricks workspace-local group to an account-level group while preserving all permissions. Follows the same phased approach as the [UCX group migration workflow](https://databrickslabs.github.io/ucx/docs/reference/workflows/#group-migration-workflow), scoped to a single group for targeted migrations.

## Prerequisites

- **Unity Catalog metastore** must be attached to the workspace
- **Account-level group** with the same name must already exist (create via Account Console, SCIM provisioning, or the UCX `create-account-groups` command)
- **Workspace admin privileges** for the caller
- Python 3.10+
- `databricks-sdk >= 0.38.0`

## Quick Start

```bash
pip install -r requirements.txt

# Dry run — snapshot and crawl permissions only, no changes made
python migrate_group.py --group "data-engineers" --dry-run

# Full migration — keeps the backup group for safety
python migrate_group.py --group "data-engineers"
```

## Migration Phases

The workflow executes six phases, matching the [UCX local group migration](https://databrickslabs.github.io/ucx/docs/reference/local-group-migration/) pattern:

```
Phase 0: Pre-flight     Verify a Unity Catalog metastore is attached
Phase 1: Snapshot        Capture group metadata (members, entitlements, roles)
                         and crawl all current permissions across the workspace
Phase 2: Rename          Rename the workspace group with a temp prefix
                         (e.g., data-engineers -> db-temp-data-engineers)
                         This frees up the original name for the account group
Phase 3: Reflect         Add the account-level group to the workspace via the
                         permission assignments API
Phase 4: Migrate         Copy all permissions from the renamed group to the
                         account group (modern API or legacy crawl-and-apply)
Phase 5: Validate        Compare group membership and verify permission coverage
Phase 6: Cleanup         Optionally delete the renamed backup group
```

## Usage

### CLI

```bash
# Basic migration (backup group preserved)
python migrate_group.py --group "data-engineers"

# Migration with automatic cleanup of the backup group
python migrate_group.py --group "data-engineers" --delete-backup

# Use legacy permission mode (manual crawl & apply instead of migration API)
python migrate_group.py --group "data-engineers" --legacy-permissions

# Deep scan — recursively scan all workspace objects for permissions
python migrate_group.py --group "data-engineers" --deep-scan

# Dry run — read-only, no changes
python migrate_group.py --group "data-engineers" --dry-run

# Specify a Databricks CLI profile
python migrate_group.py --group "data-engineers" --profile my-workspace

# Use databricks-cli auth with a profile
python migrate_group.py --group "data-engineers" --profile my-workspace --auth-type databricks-cli

# Custom rename prefix
python migrate_group.py --group "data-engineers" --prefix "ucx-renamed-"

# Verbose logging
python migrate_group.py --group "data-engineers" -v
```

### Databricks Notebook

Import `migrate_group_notebook.py` into your Databricks workspace. It provides interactive widgets for:

| Widget | Description |
|---|---|
| `group_name` | Name of the workspace group to migrate |
| `renamed_prefix` | Prefix for the temp group (default: `db-temp-`) |
| `permission_mode` | `modern_api` (recommended) or `legacy_crawl` |
| `deep_scan` | Recursively scan all workspace objects for permissions |
| `delete_backup` | Whether to delete the backup group after migration |

Run cells sequentially. Each phase is a separate cell so you can inspect results before proceeding.

## Authentication

The tool uses the standard Databricks SDK authentication chain. Any of these will work:

1. **Environment variables**: `DATABRICKS_HOST` + `DATABRICKS_TOKEN`
2. **CLI profile**: `--profile <name>` (reads `~/.databrickscfg`)
3. **CLI profile + auth type override**: `--profile <name> --auth-type databricks-cli` (forces the SDK to use Databricks CLI auth for that profile)
4. **Azure/GCP/AWS** managed identity or OAuth (auto-detected by the SDK)
5. **Explicit flags**: `--host` and `--token`

The `--auth-type` flag accepts any auth type supported by the SDK: `databricks-cli`, `pat`, `oauth-m2m`, `azure-cli`, etc.

## Project Structure

```
UCXmini_MigrateGroup/
  config.py                   Configuration dataclass with all tunable parameters
  group_manager.py            Group rename, reflect, delete with retry logic
  permission_manager.py       Permission crawling and application (modern + legacy)
  migrate_group.py            CLI entry point — orchestrates all phases
  migrate_group_notebook.py   Databricks notebook version with widgets
  requirements.txt            Python dependencies
```

## Permission Coverage

### Modern API (default, recommended)

Uses the Databricks `/api/2.0/permissionmigration` endpoint, which copies permissions server-side in paginated batches. This handles most permission types in a single call.

### Legacy Mode (`--legacy-permissions`)

Manually crawls and re-applies permissions across these object types:

| Category | Object types |
|---|---|
| Compute | Clusters, cluster policies, instance pools |
| SQL | SQL warehouses |
| Workflows | Jobs, pipelines (DLT) |
| ML | MLflow experiments, registered models, serving endpoints (user-created only; system/Foundation Model API endpoints are skipped) |
| Workspace | Directories, notebooks, files, repos (notebooks/files/repos require `--deep-scan`) |
| Security | Secret scopes (handled separately in both modes) |

### Workspace Object Scanning

By default, only **top-level directories** under `/` are scanned. Since directory permissions cascade to children, this catches inherited permissions. However, permissions set directly on individual notebooks, files, or subdirectories deeper in the tree will be missed.

Use `--deep-scan` to recursively walk the entire workspace tree and check permissions on every object:

```bash
python migrate_group.py --group "data-engineers" --deep-scan
```

Deep scan covers these additional object types:
- **Notebooks** — individual notebook-level permissions
- **Files** — file-level permissions
- **Repos** — repo-level permissions
- **Nested directories** — permissions set on subdirectories that differ from their parent

Progress is logged every 500 objects. This can be slow on large workspaces with thousands of objects.

### Secret Scopes

Secret scope ACLs are not covered by either the generic permissions API or the permission migration API. Both modes crawl and apply secret scope permissions as a separate step.

## Key Design Decisions

### Idempotent and Resumable

If the workflow is interrupted (network failure, timeout, Ctrl+C), re-running the same command detects the already-renamed group and resumes from where it left off. No manual cleanup needed.

### Eventual Consistency Handling

The Databricks SCIM API has eventual consistency with caches up to ~60 seconds. Every mutating operation (rename, delete) follows a three-step confirmation pattern from UCX:

1. **Execute** the API call with retries on transient errors
2. **Confirm via GET** — read the group directly and verify the change
3. **Double-check** — require two consecutive successful confirmations to rule out stale cache reads

### Account Group Must Pre-Exist

This tool does **not** create account-level groups. The account group must exist before migration. This matches the UCX design and ensures the account group is properly set up with the correct membership via your identity provider (SCIM, Entra ID, Okta, etc.).

### Backup Group Preserved by Default

The renamed workspace group (`db-temp-<name>`) is kept after migration as a safety net. Pass `--delete-backup` only after you have verified the migration is correct. You can also delete it later:

```bash
python migrate_group.py --group "data-engineers" --delete-backup
```

### Single Group Scope

Unlike UCX which operates on all groups (or a filtered set), this tool targets exactly one group. This is useful for:

- Testing the migration process on a single group before rolling out
- Migrating a specific group that was missed or added after a bulk migration
- Targeted remediation when a group's permissions need to be re-migrated

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `Account-level group not found` | Account group doesn't exist yet | Create it via Account Console or SCIM |
| `No metastore attached` | Workspace missing UC metastore | Attach via Account Console or `databricks unity-catalog metastores assign` |
| `Rename not confirmed within 90s` | API eventual consistency delay | Re-run the command — it will resume |
| Low permission coverage in validation | Some permissions need manual review | Check `--verbose` output for specific failures; try `--deep-scan` for workspace objects |
| `Group not found` after interruption | Group was renamed but migration didn't finish | Re-run the same command — it detects the temp group |
| `not a valid Inference Endpoint ID` | System/FMAPI endpoints don't support permissions | These are automatically skipped — no action needed |

## References

- [UCX Local Group Migration](https://databrickslabs.github.io/ucx/docs/reference/local-group-migration/)
- [UCX Group Migration Workflow](https://databrickslabs.github.io/ucx/docs/reference/workflows/#group-migration-workflow)
- [UCX Source Code](https://github.com/databrickslabs/ucx)
- [Databricks Permission Migration API](https://docs.databricks.com/api/workspace/permissionmigration)
