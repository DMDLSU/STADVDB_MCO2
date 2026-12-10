import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")
load_dotenv()

APP_ENV = os.getenv("APP_ENV", "local").strip().lower()
CURRENT_NODE = os.getenv("CURRENT_NODE", "node1").strip().lower()
DB_NAME = os.getenv("DB_NAME", "stadvdb_mco2").strip()
DB_USER = os.getenv("DB_USER", "mco2_app").strip()
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DB_CONNECT_TIMEOUT = int(os.getenv("DB_CONNECT_TIMEOUT", "3"))
DB_POOL_SIZE = int(os.getenv("DB_POOL_SIZE", "5"))

VALID_ISOLATION_LEVELS = (
    "READ UNCOMMITTED",
    "READ COMMITTED",
    "REPEATABLE READ",
    "SERIALIZABLE",
)
DB_ISOLATION_LEVEL = os.getenv("DB_ISOLATION_LEVEL", "REPEATABLE READ").strip().upper()
if DB_ISOLATION_LEVEL not in VALID_ISOLATION_LEVELS:
    raise ValueError(
        f"Invalid DB_ISOLATION_LEVEL: {DB_ISOLATION_LEVEL!r}. "
        f"Expected one of {', '.join(VALID_ISOLATION_LEVELS)}."
    )

TX_LOG_FILE = os.getenv("TX_LOG_FILE", "").strip()
RECOVERY_POLL_INTERVAL_SECONDS = float(
    os.getenv("RECOVERY_POLL_INTERVAL_SECONDS", "5")
)
RECOVERY_AUTO_ENABLED = os.getenv("RECOVERY_AUTO_ENABLED", "true").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)

NODE_LABELS = {
    "node1": "Central (Full)",
    "node2": "Store 1 Fragment",
    "node3": "Store 2 Fragment",
}

CLOUD_NODES = {
    "node1": {"host": "10.20.201.6", "port": 3306, "label": NODE_LABELS["node1"]},
    "node2": {"host": "10.20.201.7", "port": 3306, "label": NODE_LABELS["node2"]},
    "node3": {"host": "10.20.201.8", "port": 3306, "label": NODE_LABELS["node3"]},
}

LOCAL_NODES = {
    "node1": {"host": "103.231.240.136", "port": 61261, "label": NODE_LABELS["node1"]},
    "node2": {"host": "103.231.240.136", "port": 61262, "label": NODE_LABELS["node2"]},
    "node3": {"host": "103.231.240.136", "port": 61263, "label": NODE_LABELS["node3"]},
}

CLOUD_APP_URLS = {
    "node1": "http://10.20.201.6:80",
    "node2": "http://10.20.201.7:80",
    "node3": "http://10.20.201.8:80",
}

LOCAL_APP_URLS: dict[str, str] = {}

VALID_NODES = ("node1", "node2", "node3")


def _env_str(key: str, default: str | None = None) -> str | None:
    val = os.getenv(key)
    if val is None or val.strip() == "":
        return default
    return val.strip()


def _env_int(key: str, default: int | None = None) -> int | None:
    val = os.getenv(key)
    if val is None or val.strip() == "":
        return default
    try:
        return int(val.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid integer for {key}: {val!r}") from exc


def get_node_configs(app_env: str | None = None) -> dict:
    env = (app_env or APP_ENV).strip().lower()
    if env == "cloud":
        base = CLOUD_NODES
    elif env == "local":
        base = LOCAL_NODES
    elif env == "custom":
        base = {
            node_id: {"host": None, "port": None, "label": NODE_LABELS[node_id]}
            for node_id in VALID_NODES
        }
    else:
        raise ValueError(f"Unsupported APP_ENV: {env}")

    default_db_name = _env_str("DB_NAME", DB_NAME)
    default_db_user = _env_str("DB_USER", DB_USER)
    default_db_password = os.getenv("DB_PASSWORD", DB_PASSWORD)
    default_timeout = _env_int("DB_CONNECT_TIMEOUT", DB_CONNECT_TIMEOUT)

    configs = {}
    for node_id in VALID_NODES:
        info = base[node_id]
        prefix = node_id.upper()

        host = _env_str(f"{prefix}_HOST", info["host"])
        port = _env_int(f"{prefix}_PORT", info["port"])
        if not host or port is None:
            raise ValueError(
                f"Missing host or port for {node_id}. "
                f"Set {prefix}_HOST and {prefix}_PORT in .env."
            )

        node_password = os.getenv(f"{prefix}_PASSWORD")
        if node_password is None:
            node_password = default_db_password

        configs[node_id] = {
            "host": host,
            "port": port,
            "label": _env_str(f"{prefix}_LABEL", info["label"]),
            "user": _env_str(f"{prefix}_USER", default_db_user),
            "password": node_password,
            "database": _env_str(f"{prefix}_DB", default_db_name),
            "connection_timeout": _env_int(
                f"{prefix}_CONNECT_TIMEOUT", default_timeout
            ),
        }
    return configs


def get_peer_app_urls(app_env: str | None = None) -> dict[str, str]:
    env = (app_env or APP_ENV).strip().lower()
    if env == "cloud":
        defaults = CLOUD_APP_URLS
    elif env == "local":
        defaults = LOCAL_APP_URLS
    else:
        defaults = {}

    urls: dict[str, str] = {}
    for node_id in VALID_NODES:
        prefix = node_id.upper()
        url = _env_str(f"{prefix}_APP_URL", defaults.get(node_id))
        if url:
            urls[node_id] = url.rstrip("/")
    return urls


if CURRENT_NODE not in VALID_NODES:
    raise ValueError(f"Invalid CURRENT_NODE: {CURRENT_NODE}")

NODE_CONFIGS = get_node_configs(APP_ENV)
PEER_APP_URLS = get_peer_app_urls(APP_ENV)
