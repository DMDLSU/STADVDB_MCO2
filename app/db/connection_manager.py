from mysql.connector import Error
from mysql.connector.pooling import MySQLConnectionPool

from config import DB_POOL_SIZE, NODE_CONFIGS

VALID_ISOLATION_LEVELS = {
    "READ UNCOMMITTED",
    "READ COMMITTED",
    "REPEATABLE READ",
    "SERIALIZABLE",
}


class NodeConnectionManager:
    def __init__(self, node_configs: dict | None = None, pool_size: int | None = None):
        self.node_configs = node_configs or NODE_CONFIGS
        self.pool_size = pool_size or DB_POOL_SIZE
        self._pools = {}

    def _get_pool(self, node_id: str) -> MySQLConnectionPool:
        if node_id not in self.node_configs:
            raise ValueError(f"Unknown node_id: {node_id}")

        if node_id not in self._pools:
            cfg = self.node_configs[node_id]
            self._pools[node_id] = MySQLConnectionPool(
                pool_name=f"{node_id}_pool",
                pool_size=self.pool_size,
                pool_reset_session=True,
                host=cfg["host"],
                port=cfg["port"],
                user=cfg["user"],
                password=cfg["password"],
                database=cfg["database"],
                connection_timeout=cfg.get("connection_timeout", 3),
            )
        return self._pools[node_id]

    def get_connection(self, node_id: str, isolation_level: str | None = None):
        existed = node_id in self._pools
        try:
            pool = self._get_pool(node_id)
            conn = pool.get_connection()
            if not conn.is_connected():
                conn.reconnect(attempts=1, delay=0)
        except Error:
            self._pools.pop(node_id, None)
            if not existed:
                raise
            pool = self._get_pool(node_id)
            conn = pool.get_connection()

        conn.autocommit = False

        if isolation_level is not None:
            level = isolation_level.strip().upper()
            if level not in VALID_ISOLATION_LEVELS:
                conn.close()
                raise ValueError(f"Invalid isolation level: {isolation_level}")
            cursor = conn.cursor()
            try:
                cursor.execute(f"SET SESSION TRANSACTION ISOLATION LEVEL {level}")
            finally:
                cursor.close()

        return conn

    def check_health(self) -> dict:
        status = {}
        for node_id in self.node_configs:
            conn = None
            cursor = None
            try:
                conn = self.get_connection(node_id)
                cursor = conn.cursor()
                cursor.execute("SELECT 1")
                cursor.fetchone()
                cursor.execute("SELECT COUNT(*) FROM store_payments")
                row_count = cursor.fetchone()[0]
                conn.commit()
                status[node_id] = {
                    "online": True,
                    "row_count": int(row_count),
                    "error": None,
                }
            except Exception as exc:
                self._pools.pop(node_id, None)
                status[node_id] = {
                    "online": False,
                    "row_count": None,
                    "error": str(exc),
                }
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()
        return status
