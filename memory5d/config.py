"""Configuration objects for the memory5d engine."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class MemoryConfig:
    """Typed configuration for a Penteract SQLite memory store."""

    db_path: Path | str
    busy_timeout_ms: int = 5000
    write_queue_maxsize: int = 256
    write_timeout_seconds: float = 30.0
    telemetry_batch_size: int = 32
    auto_migrate: bool = True
    migration_backup_dir: Path | str | None = None

    def __post_init__(self) -> None:
        if isinstance(self.db_path, str):
            stripped = self.db_path.strip()
            if not stripped:
                raise ValueError("db_path must be a non-empty path")
            object.__setattr__(self, "db_path", Path(stripped))
        elif not isinstance(self.db_path, Path):
            raise TypeError("db_path must be a pathlib.Path or str")

        if self.migration_backup_dir is not None:
            if isinstance(self.migration_backup_dir, str):
                stripped_bak = self.migration_backup_dir.strip()
                if not stripped_bak:
                    raise ValueError("migration_backup_dir must be a non-empty path or None")
                object.__setattr__(self, "migration_backup_dir", Path(stripped_bak))
            elif not isinstance(self.migration_backup_dir, Path):
                raise TypeError("migration_backup_dir must be a pathlib.Path, str, or None")

        if self.busy_timeout_ms <= 0:
            raise ValueError("busy_timeout_ms must be > 0")
        if self.write_queue_maxsize <= 0:
            raise ValueError("write_queue_maxsize must be > 0")
        if self.write_timeout_seconds <= 0:
            raise ValueError("write_timeout_seconds must be > 0")
        if self.telemetry_batch_size <= 0:
            raise ValueError("telemetry_batch_size must be > 0")
        if not isinstance(self.auto_migrate, bool):
            raise TypeError("auto_migrate must be a bool")

    @property
    def resolved_db_path(self) -> Path:
        assert isinstance(self.db_path, Path)
        return self.db_path

    @property
    def resolved_migration_backup_dir(self) -> Path | None:
        if self.migration_backup_dir is None:
            return None
        assert isinstance(self.migration_backup_dir, Path)
        return self.migration_backup_dir
