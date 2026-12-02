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

CLOUD_NODES = {
    "node1": {"host": "10.20.201.6", "port": 3306, "label": "Central (Full)"},
    "node2": {"host": "10.20.201.7", "port": 3306, "label": "Store 1 Fragment"},
    "node3": {"host": "10.20.201.8", "port": 3306, "label": "Store 2 Fragment"},
}

LOCAL_NODES = {
    "node1": {"host": "103.231.240.136", "port": 61261, "label": "Central (Full)"},
    "node2": {"host": "103.231.240.136", "port": 61262, "label": "Store 1 Fragment"},
    "node3": {"host": "103.231.240.136", "port": 61263, "label": "Store 2 Fragment"},
}

VALID_NODES = ("node1", "node2", "node3")


def get_node_configs(app_env: str | None = None) -> dict:
    env = (app_env or APP_ENV).strip().lower()
    if env == "cloud":
        base = CLOUD_NODES
    elif env == "local":
        base = LOCAL_NODES
    else:
        raise ValueError(f"Unsupported APP_ENV: {env}")

    configs = {}
    for node_id, info in base.items():
        configs[node_id] = {
            "host": info["host"],
            "port": info["port"],
            "label": info["label"],
            "user": DB_USER,
            "password": DB_PASSWORD,
            "database": DB_NAME,
            "connection_timeout": DB_CONNECT_TIMEOUT,
        }
    return configs


if CURRENT_NODE not in VALID_NODES:
    raise ValueError(f"Invalid CURRENT_NODE: {CURRENT_NODE}")

NODE_CONFIGS = get_node_configs(APP_ENV)
