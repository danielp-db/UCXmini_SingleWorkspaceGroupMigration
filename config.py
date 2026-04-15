"""Configuration for single-group migration."""

from dataclasses import dataclass, field
from datetime import timedelta


@dataclass
class MigrationConfig:
    """Configuration for migrating a single workspace group to account level."""

    # The workspace group name to migrate
    group_name: str

    # Prefix for the temporary renamed workspace group
    renamed_group_prefix: str = "db-temp-"

    # Whether to use the modern permission migration API (recommended)
    # When False, falls back to manual permission crawl-and-apply
    use_permission_migration_api: bool = True

    # Whether to delete the backup (renamed) workspace group after migration
    delete_backup_group: bool = False

    # Databricks host URL (if not using environment variable DATABRICKS_HOST)
    host: str | None = None

    # Databricks token (if not using environment variable DATABRICKS_TOKEN)
    token: str | None = None

    # Databricks profile name from ~/.databrickscfg
    profile: str | None = None

    # Explicit auth type (e.g., "databricks-cli", "pat", "oauth-m2m")
    # When set, overrides the SDK's auto-detection for this profile/host
    auth_type: str | None = None

    # Rate limiting
    rename_max_requests_per_minute: int = 10
    reflect_max_requests_per_call: int = 5
    delete_max_requests_per_minute: int = 35

    # Retry / consistency timeouts
    rename_timeout: timedelta = field(default_factory=lambda: timedelta(seconds=90))
    reflect_timeout: timedelta = field(default_factory=lambda: timedelta(seconds=90))
    delete_timeout: timedelta = field(default_factory=lambda: timedelta(seconds=90))
    enumeration_timeout: timedelta = field(default_factory=lambda: timedelta(minutes=5))

    # Permission migration batch size (for the modern API)
    permission_batch_size: int = 1000

    # Deep scan: recursively scan all workspace objects (notebooks, dirs, files, repos)
    # When False (default), only scans top-level directories
    deep_scan: bool = False

    @property
    def temporary_name(self) -> str:
        return f"{self.renamed_group_prefix}{self.group_name}"
