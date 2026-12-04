# STADVDB MCO2 — Distributed Store Payments Web App

A Python + FastAPI web application implementing application-level horizontal sharding and location/fragmentation transparency across three MySQL 8+ nodes (`node1`, `node2`, `node3`) using the Sakila `store_payments` dataset (16,044 rows).

## Architecture & Node Endpoints

| Logical Node | `CURRENT_NODE` | Proxmox Host | Cloud MySQL (`APP_ENV=cloud`) | Local Dev MySQL (`APP_ENV=local`) | Live HTTP URL |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Central (Full — 16,044 rows) | `node1` | `server0` | `10.20.201.6:3306` | `103.231.240.136:61261` | `http://103.231.240.136:10262` |
| Store 1 Fragment (8,054 rows) | `node2` | `server1` | `10.20.201.7:3306` | `103.231.240.136:61262` | `http://103.231.240.136:10263` |
| Store 2 Fragment (7,990 rows) | `node3` | `server2` | `10.20.201.8:3306` | `103.231.240.136:61263` | `http://103.231.240.136:10264` |

- **Fragmentation Rule:** `store_id = 1` -> `node2`, `store_id = 2` -> `node3`. `node1` holds the full dataset.
- **Write Routing:** Every insert, update, and delete writes to `node1` + the owning shard (`node2` or `node3`).
- **Read Transparency:** Any node can search, view, edit, delete, and report on all 16,044 payments, with automatic fallback if a node is offline.

## Project Structure

```text
mco2/
├── .gitignore
├── README.md
├── app/
│   ├── .env.example
│   ├── config.py
│   ├── main.py
│   ├── requirements.txt
│   ├── db/
│   │   └── connection_manager.py
│   ├── sharding/
│   │   └── router.py
│   ├── services/
│   │   ├── hooks.py
│   │   └── payment_service.py
│   ├── static/
│   │   └── style.css
│   ├── templates/
│   │   ├── base.html
│   │   ├── edit_payment.html
│   │   ├── index.html
│   │   ├── new_payment.html
│   │   └── reports.html
│   └── tests/
│       └── test_router.py
├── docs/
│   └── MEMBER1_HANDOFF.md
└── infra/
    └── mco2-app.service
```

## Running Locally (Windows / Mac / Linux)

1. Copy `app/.env.example` to `app/.env` and set `DB_PASSWORD` (ask the team for the `mco2_app` password):
   ```env
   APP_ENV=local
   CURRENT_NODE=node1
   DB_NAME=stadvdb_mco2
   DB_USER=mco2_app
   DB_PASSWORD=YOUR_PASSWORD_HERE
   ```
2. Create a virtual environment, install dependencies, and run Uvicorn from the `app/` directory:
   ```powershell
   cd app
   python -m venv venv
   .\venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   uvicorn main:app --reload --port 8000
   ```
3. Open `http://127.0.0.1:8000` in your browser (or `http://127.0.0.1:8000/health` for node status JSON).

## Running Unit & Step 5 Evaluation Tests

From the repository root:

```powershell
# Run unit & Step 5 evaluation tests via pytest
pytest app/tests/test_step5_evaluation.py -v

# Execute all 7 MCO2 Step 3 & Step 4 test cases 3x each and log results to logs/step5/
python app/scripts/step5/run_all_step5_tests.py --runs 3

# Run against live Proxmox MySQL nodes (once app/.env is configured)
python app/scripts/step5/run_all_step5_tests.py --runs 3 --mode live
```

See `docs/step5_test_cases_and_results.md` for the full test-case specification matrix, isolation-level results, and Technical Report Appendix guide.

## Deploying & Running on Proxmox (`server0`, `server1`, `server2`)

1. Copy the contents of `app/` to `/opt/mco2-app` and `infra/mco2-app.service` to `/etc/systemd/system/mco2-app.service` on each container.
2. Create `/opt/mco2-app/.env` on each container with `APP_ENV=cloud`, the node's `CURRENT_NODE` (`node1`, `node2`, or `node3`), and `DB_PASSWORD`.
3. Set up the Python virtual environment and enable the service:
   ```bash
   cd /opt/mco2-app
   python3 -m venv venv
   /opt/mco2-app/venv/bin/pip install -r requirements.txt
   systemctl daemon-reload
   systemctl enable --now mco2-app
   systemctl status mco2-app --no-pager
   ```

### Useful Proxmox Console Commands

- Start / restart / stop the background service:
  ```bash
  systemctl start mco2-app
  systemctl restart mco2-app
  systemctl stop mco2-app
  ```
- View live application logs:
  ```bash
  journalctl -u mco2-app -f
  ```
- Run manually in the foreground for debugging (stop the service first so port 80 is free):
  ```bash
  systemctl stop mco2-app
  cd /opt/mco2-app
  /opt/mco2-app/venv/bin/uvicorn main:app --host 0.0.0.0 --port 80
  ```
- Reset a node's database back to the clean 16,044-row Sakila seed:
  ```bash
  mysql -u root -p stadvdb_mco2 < /root/clean_seed.sql
  ```

