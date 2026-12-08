from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class WorkerConfig:
    api_base: str
    worker_id: str | None
    tags: list[str] = field(default_factory=list)
    slots: int = 1
    cache_dir: Path = Path.home() / ".collector-platform"
    isolate: bool = True
    poll_interval: float = 2.0
    download_timeout: float = 120.0
    token: str = ""

    @property
    def packages_dir(self) -> Path:
        return self.cache_dir / "packages"

    @property
    def venvs_dir(self) -> Path:
        return self.cache_dir / "venvs"

    @property
    def work_dir(self) -> Path:
        return self.cache_dir / "work"

    @property
    def logs_dir(self) -> Path:
        return self.cache_dir / "logs"

    def ensure_dirs(self) -> None:
        for directory in (self.packages_dir, self.venvs_dir, self.work_dir, self.logs_dir):
            directory.mkdir(parents=True, exist_ok=True)