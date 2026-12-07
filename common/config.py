"""Central configuration, read from environment variables (see .env.example)."""
import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _load_dotenv(path: Path = ROOT / ".env") -> None:
    """Minimal .env loader (no extra dependency). Existing environment variables win."""
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        line = line.split("#", 1)[0].strip()
        if "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


_load_dotenv()


def _env(key: str, default: str) -> str:
    return os.environ.get(key, default)


@dataclass(frozen=True)
class Settings:
    wh_host: str = field(default_factory=lambda: _env("WAREHOUSE_HOST", "localhost"))
    wh_port: int = field(default_factory=lambda: int(_env("WAREHOUSE_PORT", "5432")))
    wh_db: str = field(default_factory=lambda: _env("WAREHOUSE_DB", "retail_dw"))
    wh_user: str = field(default_factory=lambda: _env("WAREHOUSE_USER", "retail"))
    wh_password: str = field(default_factory=lambda: _env("WAREHOUSE_PASSWORD", "retail_pw"))
    crm_db: str = field(default_factory=lambda: _env("CRM_DB", "crm_source"))
    sales_api_url: str = field(default_factory=lambda: _env("SALES_API_URL", "http://localhost:5050"))
    data_dir: Path = field(default_factory=lambda: (ROOT / _env("DATA_DIR", "data")).resolve())
    reports_dir: Path = field(default_factory=lambda: (ROOT / _env("REPORTS_DIR", "reports")).resolve())
    dbt_bin: str = field(default_factory=lambda: _env("DBT_BIN", "dbt"))
    dbt_dir: Path = ROOT / "dbt"
    alert_webhook_url: str = field(default_factory=lambda: _env("ALERT_WEBHOOK_URL", ""))

    def dsn(self, db: str | None = None) -> str:
        return (f"host={self.wh_host} port={self.wh_port} dbname={db or self.wh_db} "
                f"user={self.wh_user} password={self.wh_password}")

    @property
    def landing_dir(self) -> Path:
        return self.data_dir / "landing"


settings = Settings()
