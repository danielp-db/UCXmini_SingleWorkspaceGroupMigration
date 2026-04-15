#!/usr/bin/env python3
"""Migrate a single workspace-local group to an account-level group.

This workflow follows the UCX group migration pattern:
  Phase 1: Snapshot  - Capture workspace group metadata and permissions
  Phase 2: Rename    - Rename workspace group with temp prefix (frees the name)
  Phase 3: Reflect   - Add the account-level group to the workspace
  Phase 4: Migrate   - Copy all permissions from the old group to the new one
  Phase 5: Validate  - Verify permissions and membership
  Phase 6: Cleanup   - Delete the renamed backup group (optional, requires --delete-backup)

Prerequisites:
  - A metastore must be attached to the workspace
  - The matching account-level group must already exist
    (create via Account Console, SCIM, or UCX `create-account-groups`)
  - Caller must have workspace admin privileges

Usage:
  # Basic migration (keeps backup group):
  python migrate_group.py --group "data-engineers"

  # Migration with automatic cleanup:
  python migrate_group.py --group "data-engineers" --delete-backup

  # Use legacy permission approach (manual crawl & apply):
  python migrate_group.py --group "data-engineers" --legacy-permissions

  # Dry-run (snapshot + permission crawl only):
  python migrate_group.py --group "data-engineers" --dry-run

  # Use a specific Databricks CLI profile:
  python migrate_group.py --group "data-engineers" --profile my-workspace
"""

import argparse
import json
import logging
import sys
import time

from databricks.sdk import WorkspaceClient

from config import MigrationConfig
from group_manager import GroupManager
from permission_manager import PermissionManager

logger = logging.getLogger(__name__)

# ANSI colors for terminal output
GREEN = "\033[92m"
YELLOW = "\033[93m"
RED = "\033[91m"
CYAN = "\033[96m"
BOLD = "\033[1m"
RESET = "\033[0m"


def banner(msg: str) -> None:
    width = max(len(msg) + 4, 60)
    logger.info("")
    logger.info("=" * width)
    logger.info(f"  {msg}")
    logger.info("=" * width)


def phase_header(phase_num: int, title: str) -> None:
    print(f"\n{BOLD}{CYAN}{'='*60}")
    print(f"  Phase {phase_num}: {title}")
    print(f"{'='*60}{RESET}\n")


def success(msg: str) -> None:
    print(f"  {GREEN}[OK]{RESET} {msg}")


def warn(msg: str) -> None:
    print(f"  {YELLOW}[WARN]{RESET} {msg}")


def error(msg: str) -> None:
    print(f"  {RED}[FAIL]{RESET} {msg}")


def info(msg: str) -> None:
    print(f"  {msg}")


def verify_metastore(ws: WorkspaceClient) -> None:
    """Verify that a Unity Catalog metastore is attached to the workspace."""
    try:
        metastore = ws.metastores.summary()
        logger.info("Metastore attached: %s (id=%s)", metastore.name, metastore.metastore_id)
        success(f"Metastore attached: {metastore.name}")
    except Exception as e:
        error(f"No metastore attached to this workspace: {e}")
        raise RuntimeError(
            "A Unity Catalog metastore must be attached before migrating groups. "
            "Run `databricks unity-catalog metastores assign` or attach via the Account Console."
        ) from e


def run_migration(config: MigrationConfig, dry_run: bool = False) -> None:
    """Execute the full single-group migration workflow."""

    # Initialize clients
    ws_kwargs = {}
    if config.host:
        ws_kwargs["host"] = config.host
    if config.token:
        ws_kwargs["token"] = config.token
    if config.profile:
        ws_kwargs["profile"] = config.profile
    if config.auth_type:
        ws_kwargs["auth_type"] = config.auth_type

    ws = WorkspaceClient(**ws_kwargs)
    group_mgr = GroupManager(ws, config)
    perm_mgr = PermissionManager(ws, config)

    start_time = time.monotonic()

    print(f"\n{BOLD}Single Group Migration: '{config.group_name}'{RESET}")
    print(f"  Workspace: {ws.config.host}")
    print(f"  Temp prefix: '{config.renamed_group_prefix}'")
    print(f"  Permission API: {'modern' if config.use_permission_migration_api else 'legacy'}")
    print(f"  Deep scan: {config.deep_scan}")
    print(f"  Delete backup: {config.delete_backup_group}")
    print(f"  Mode: {'DRY RUN' if dry_run else 'LIVE'}")

    # ----------------------------------------------------------------
    # Pre-flight: Verify metastore
    # ----------------------------------------------------------------
    phase_header(0, "Pre-flight Checks")
    verify_metastore(ws)

    # ----------------------------------------------------------------
    # Phase 1: Snapshot
    # ----------------------------------------------------------------
    phase_header(1, "Snapshot Workspace Group")
    snapshot = group_mgr.snapshot_group()
    success(f"Group: {snapshot.name} (id={snapshot.id})")
    success(f"Members: {len(snapshot.members) if snapshot.members else 0}")
    success(f"Entitlements: {snapshot.entitlements or 'none'}")
    if snapshot.external_id:
        success(f"External ID: {snapshot.external_id}")

    # Crawl permissions (needed for both legacy mode and validation).
    # If the group was already renamed in a prior partial run, crawl under the temp name.
    info("Crawling current permissions...")
    crawl_name = config.temporary_name if group_mgr.find_group(config.temporary_name) else config.group_name
    perm_report = perm_mgr.crawl_permissions(crawl_name)
    success(f"Scanned {perm_report.total_objects_scanned} objects")
    success(f"Found {perm_report.permissions_found} permissions")

    if perm_report.details:
        info("\n  Permission summary:")
        by_type: dict[str, int] = {}
        for rec in perm_report.details:
            by_type[rec.object_type] = by_type.get(rec.object_type, 0) + 1
        for obj_type, count in sorted(by_type.items()):
            info(f"    {obj_type}: {count}")

    # Crawl secret scopes separately
    secret_perms = perm_mgr.crawl_secret_scope_permissions(crawl_name)
    if secret_perms:
        success(f"Found {len(secret_perms)} secret scope permissions")

    if dry_run:
        print(f"\n{BOLD}{YELLOW}DRY RUN complete. No changes were made.{RESET}")
        _print_summary(config, snapshot, perm_report, secret_perms, 0, dry_run=True)
        return

    # ----------------------------------------------------------------
    # Phase 2: Rename workspace group
    # ----------------------------------------------------------------
    phase_header(2, "Rename Workspace Group")
    info(f"Renaming '{config.group_name}' -> '{config.temporary_name}'...")
    group_mgr.rename_group()
    success(f"Renamed to '{config.temporary_name}'")

    # ----------------------------------------------------------------
    # Phase 3: Reflect account group
    # ----------------------------------------------------------------
    phase_header(3, "Reflect Account Group into Workspace")
    info(f"Looking for account-level group '{config.group_name}'...")
    account_group = group_mgr.reflect_account_group()
    success(f"Account group '{config.group_name}' (id={account_group.id}) reflected into workspace")

    # ----------------------------------------------------------------
    # Phase 4: Migrate permissions
    # ----------------------------------------------------------------
    phase_header(4, "Migrate Permissions")

    if config.use_permission_migration_api:
        info("Using modern permission migration API...")
        api_count = perm_mgr.apply_permissions_via_api(
            workspace_group_id=snapshot.id,
            account_group_id=account_group.id,
        )
        success(f"API migrated {api_count} permissions")
    else:
        info("Using legacy permission crawl & apply...")
        perm_mgr.apply_permissions(
            report=perm_report,
            source_group=config.temporary_name,
            target_group=config.group_name,
        )
        success(f"Applied {perm_report.permissions_applied} permissions")
        if perm_report.permissions_failed:
            warn(f"Failed to apply {perm_report.permissions_failed} permissions")

    # Apply secret scope permissions (not covered by the migration API)
    if secret_perms:
        info("Applying secret scope permissions...")
        sec_applied, sec_failed = perm_mgr.apply_secret_scope_permissions(
            secret_perms, config.group_name
        )
        success(f"Secret scopes: {sec_applied} applied, {sec_failed} failed")

    # ----------------------------------------------------------------
    # Phase 5: Validate
    # ----------------------------------------------------------------
    phase_header(5, "Validate Migration")

    # Validate group membership
    info("Comparing group membership...")
    membership = group_mgr.validate_group_membership()
    if membership["members_match"]:
        success(
            f"Membership matches: {membership['account_member_count']} members"
        )
    else:
        warn(
            f"Membership differs: workspace={membership['workspace_member_count']}, "
            f"account={membership['account_member_count']}"
        )
        if membership["missing_in_account"]:
            warn(f"  Missing in account group: {membership['missing_in_account']}")
        if membership["extra_in_account"]:
            info(f"  Extra in account group: {membership['extra_in_account']}")

    # Verify permissions on the new account group
    info("Verifying permissions on account group...")
    verify_report = perm_mgr.crawl_permissions(config.group_name)
    success(f"Account group has {verify_report.permissions_found} permissions")

    if perm_report.permissions_found > 0:
        coverage = (verify_report.permissions_found / perm_report.permissions_found) * 100
        if coverage >= 100:
            success(f"Permission coverage: {coverage:.0f}%")
        elif coverage >= 90:
            warn(f"Permission coverage: {coverage:.0f}% (some may require manual review)")
        else:
            warn(f"Permission coverage: {coverage:.0f}% (review manually)")

    # ----------------------------------------------------------------
    # Phase 6: Cleanup (optional)
    # ----------------------------------------------------------------
    if config.delete_backup_group:
        phase_header(6, "Delete Backup Group")
        info(f"Deleting backup group '{config.temporary_name}'...")
        group_mgr.delete_backup_group()
        success(f"Backup group '{config.temporary_name}' deleted")
    else:
        phase_header(6, "Cleanup (Skipped)")
        info(
            f"Backup group '{config.temporary_name}' preserved. "
            f"Delete manually or re-run with --delete-backup when ready."
        )

    elapsed = time.monotonic() - start_time
    _print_summary(config, snapshot, perm_report, secret_perms, elapsed)


def _print_summary(config, snapshot, perm_report, secret_perms, elapsed, dry_run=False):
    print(f"\n{BOLD}{'='*60}")
    print(f"  Migration {'Report (DRY RUN)' if dry_run else 'Complete'}")
    print(f"{'='*60}{RESET}")
    print(f"  Group:              {config.group_name}")
    print(f"  Group ID:           {snapshot.id}")
    print(f"  Members:            {len(snapshot.members) if snapshot.members else 0}")
    print(f"  Permissions found:  {perm_report.permissions_found}")
    print(f"  Secret scopes:      {len(secret_perms)}")
    if not dry_run:
        print(f"  Backup group:       {'deleted' if config.delete_backup_group else config.temporary_name}")
        print(f"  Elapsed:            {elapsed:.1f}s")
    if perm_report.errors:
        print(f"  Errors:             {len(perm_report.errors)}")
        for err in perm_report.errors[:5]:
            print(f"    - {err}")
        if len(perm_report.errors) > 5:
            print(f"    ... and {len(perm_report.errors) - 5} more")
    print()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Migrate a single workspace-local group to account-level, preserving all permissions.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s --group "data-engineers"
  %(prog)s --group "data-engineers" --delete-backup
  %(prog)s --group "data-engineers" --legacy-permissions
  %(prog)s --group "data-engineers" --dry-run
  %(prog)s --group "data-engineers" --profile my-workspace
  %(prog)s --group "data-engineers" --profile my-workspace --auth-type databricks-cli
        """,
    )
    parser.add_argument(
        "--group", "-g",
        required=True,
        help="Name of the workspace-local group to migrate",
    )
    parser.add_argument(
        "--prefix",
        default="db-temp-",
        help="Prefix for the temporary renamed group (default: 'db-temp-')",
    )
    parser.add_argument(
        "--delete-backup",
        action="store_true",
        help="Delete the renamed workspace group after migration",
    )
    parser.add_argument(
        "--legacy-permissions",
        action="store_true",
        help="Use legacy permission crawl & apply instead of the modern migration API",
    )
    parser.add_argument(
        "--deep-scan",
        action="store_true",
        help="Recursively scan all workspace objects (notebooks, dirs, files, repos) for permissions",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Only snapshot and crawl permissions; don't make changes",
    )
    parser.add_argument(
        "--host",
        help="Databricks workspace URL (overrides DATABRICKS_HOST env var)",
    )
    parser.add_argument(
        "--token",
        help="Databricks personal access token (overrides DATABRICKS_TOKEN env var)",
    )
    parser.add_argument(
        "--profile",
        help="Databricks CLI profile name from ~/.databrickscfg",
    )
    parser.add_argument(
        "--auth-type",
        help="Auth type to use (e.g., 'databricks-cli', 'pat', 'oauth-m2m')",
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Enable verbose/debug logging",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    # Configure logging
    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    # Suppress noisy SDK logging unless verbose
    if not args.verbose:
        logging.getLogger("databricks.sdk").setLevel(logging.WARNING)
        logging.getLogger("urllib3").setLevel(logging.WARNING)

    config = MigrationConfig(
        group_name=args.group,
        renamed_group_prefix=args.prefix,
        use_permission_migration_api=not args.legacy_permissions,
        delete_backup_group=args.delete_backup,
        host=args.host,
        token=args.token,
        profile=args.profile,
        auth_type=args.auth_type,
        deep_scan=args.deep_scan,
    )

    try:
        run_migration(config, dry_run=args.dry_run)
    except KeyboardInterrupt:
        print(f"\n{YELLOW}Migration interrupted by user.{RESET}")
        print(f"The workspace group may have been renamed to '{config.temporary_name}'.")
        print("Re-run the same command to resume from where it left off.")
        sys.exit(130)
    except Exception as e:
        error(str(e))
        logger.debug("Full traceback:", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
