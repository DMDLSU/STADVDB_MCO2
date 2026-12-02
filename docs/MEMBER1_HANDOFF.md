# Member 1 Handoff Guide (STADVDB MCO2)

This document summarizes the database setup, endpoints, deployment steps, and code extension points for Members 2, 3, and 4.

## 1. Node Endpoints

| Logical Node | `CURRENT_NODE` | Proxmox Host | Cloud Internal MySQL (`APP_ENV=cloud`) | Local Dev MySQL (`APP_ENV=local`) | Live HTTP URL |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Central (Full) | `node1` | `server0` | `10.20.201.6:3306` | `103.231.240.136:61261` | `http://103.231.240.136:10262` |
| Store 1 Fragment | `node2` | `server1` | `10.20.201.7:3306` | `103.231.240.136:61262` | `http://103.231.240.136:10263` |
| Store 2 Fragment | `node3` | `server2` | `10.20.201.8:3306` | `103.231.240.136:61263` | `http://103.231.240.136:10264` |

Database name: `stadvdb_mco2`  
Application user: `'mco2_app'@'%'` (credentials configured in `.env`, never committed to git).

## 2. Database Schema & Verified Row Counts

All three nodes use InnoDB with staggered auto-increment (`auto_increment_increment = 3`, offsets `1`, `2`, `3`, starting at `16051`, `16052`, `16053`).

```sql
CREATE TABLE store_payments (
    payment_id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    customer_name VARCHAR(100) NOT NULL,
    store_id TINYINT NOT NULL,
    amount DECIMAL(5, 2) NOT NULL,
    payment_date DATETIME NOT NULL
) ENGINE=InnoDB;
```

Verified Sakila seed counts:
- `node1` (`server0`): **16,044 rows** (Store 1: 8,054; Store 2: 7,990)
- `node2` (`server1`): **8,054 rows** (`store_id = 1`, IDs `1..16046`)
- `node3` (`server2`): **7,990 rows** (`store_id = 2`, IDs `4..16049`)

## 3. Resetting a Node to Clean Seed State

Each Proxmox container has `/root/clean_seed.sql` saved. To reset a node after concurrency or crash tests:

```bash
mysql -u root -p stadvdb_mco2 < /root/clean_seed.sql
```

## 4. Running Locally (`APP_ENV=local`)

1. Copy `app/.env.example` to `app/.env` and fill in `DB_PASSWORD`.
2. Install dependencies and start the app from `app/`:

```bash
cd app
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
uvicorn main:app --reload --port 8000
```

Run unit tests:

```bash
pytest app/tests/test_router.py -v
```

## 5. Deploying to Proxmox Containers (`server0`, `server1`, `server2`)

Copy the contents of `app/` to `/opt/mco2-app` and `infra/mco2-app.service` to `/etc/systemd/system/mco2-app.service` on each node, create `/opt/mco2-app/.env` with `APP_ENV=cloud` and the container's `CURRENT_NODE` (`node1`, `node2`, or `node3`), then set up the virtual environment and start the `systemd` unit:

```bash
cd /opt/mco2-app
python3 -m venv venv
/opt/mco2-app/venv/bin/pip install -r requirements.txt
systemctl daemon-reload
systemctl enable --now mco2-app
systemctl status mco2-app
```

Verify each container:
- `http://103.231.240.136:10262/health` (`node1`)
- `http://103.231.240.136:10263/health` (`node2`)
- `http://103.231.240.136:10264/health` (`node3`)

## 6. Extension Points for Members 2 and 3

| File | Purpose | How to Extend |
| :--- | :--- | :--- |
| `app/db/connection_manager.py` | Per-node `MySQLConnectionPool` with 3s connect timeout | Call `conn_manager.get_connection(node_id, isolation_level="SERIALIZABLE")` to obtain a non-autocommit connection with a specific session isolation level. |
| `app/sharding/router.py` | Deterministic routing (`store_id` 1 -> `node2`, 2 -> `node3`) and read fallback plans | Use `resolve_shard`, `get_write_targets`, `get_read_groups`, and `get_read_plan` without duplicating node logic. |
| `app/services/hooks.py` | `ReplicationHook` and `RecoveryHook` base classes | Subclass `ReplicationHook` (Member 2) to customize isolation levels, target ordering, locking, or replication timing. Subclass `RecoveryHook` (Member 3) to simulate node failures in `before_node_operation`, log missed writes in `on_write_failure`, and replay them in `on_node_recovered`. |
| `app/services/payment_service.py` | Core CRUD, search, and revenue report logic | Pass custom `replication_hook` and `recovery_hook` instances into `PaymentService(...)` in `app/main.py`. |
