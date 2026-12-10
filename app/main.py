from contextlib import asynccontextmanager
from datetime import datetime
import json
from urllib.parse import quote_plus, urlsplit
from urllib.request import Request as UrlRequest, urlopen

from fastapi import FastAPI, Form, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

from config import (
    APP_ENV,
    BASE_DIR,
    CURRENT_NODE,
    DB_ISOLATION_LEVEL,
    NODE_CONFIGS,
    PEER_APP_URLS,
    RECOVERY_AUTO_ENABLED,
    RECOVERY_POLL_INTERVAL_SECONDS,
    TX_LOG_FILE,
    VALID_ISOLATION_LEVELS,
)
from db.connection_manager import NodeConnectionManager
from services.anomaly_demo import ConcurrencyAnomalyDemo
from services.conflict_resolver import LastWriterWinsResolver
from services.hooks import ConfigurableReplicationHook
from services.payment_service import PaymentService
from services.recovery_service import RecoveryService, SimulatedFailureRecoveryHook
from services.replication_log import ReplicationLogStore
from services.replicator import Replicator
from services.tx_event_log import TxEventLogger
from services.tx_logger import TransactionLogger
from services.write_path import WritePath
from sharding.router import ShardRouter

conn_manager = NodeConnectionManager(NODE_CONFIGS)
router = ShardRouter()
tx_logger = TransactionLogger()
event_logger = TxEventLogger(log_file=TX_LOG_FILE or None)
replication_hook = ConfigurableReplicationHook(isolation_level=DB_ISOLATION_LEVEL)
recovery_hook = SimulatedFailureRecoveryHook()
conflict_resolver = LastWriterWinsResolver()
replication_log = ReplicationLogStore(conn_manager)
replicator = Replicator(
    conn_manager=conn_manager,
    router=router,
    recovery_hook=recovery_hook,
    conflict_resolver=conflict_resolver,
    replication_log=replication_log,
    event_logger=event_logger,
)
write_path = WritePath(
    conn_manager=conn_manager,
    router=router,
    current_node=CURRENT_NODE,
    replication_hook=replication_hook,
    recovery_hook=recovery_hook,
    replicator=replicator,
    event_logger=event_logger,
    primary_failover=True,
)
payment_service = PaymentService(
    conn_manager,
    router,
    CURRENT_NODE,
    replication_hook=replication_hook,
    recovery_hook=recovery_hook,
    tx_logger=tx_logger,
    write_path=write_path,
    event_logger=event_logger,
)
recovery_service = RecoveryService(
    conn_manager=conn_manager,
    router=router,
    replicator=replicator,
    replication_log=replication_log,
    recovery_hook=recovery_hook,
    replication_hook=replication_hook,
    event_logger=event_logger,
    poll_interval_seconds=RECOVERY_POLL_INTERVAL_SECONDS,
    auto_recovery_enabled=RECOVERY_AUTO_ENABLED,
)
anomaly_demo = ConcurrencyAnomalyDemo(
    conn_manager=conn_manager,
    current_node=CURRENT_NODE,
    replication_hook=replication_hook,
    event_logger=event_logger,
)
_last_anomaly_demo: dict | None = None


@asynccontextmanager
async def _lifespan(_app: FastAPI):
    recovery_service.start_poller()
    try:
        yield
    finally:
        recovery_service.stop_poller()


app = FastAPI(title="STADVDB MCO2 Store Payments", lifespan=_lifespan)

app.mount("/static", StaticFiles(directory=str(BASE_DIR / "static")), name="static")
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))


class PaymentCreate(BaseModel):
    customer_name: str
    store_id: int
    amount: float
    payment_date: str | None = None


class PaymentUpdate(BaseModel):
    customer_name: str
    amount: float


class IsolationLevelUpdate(BaseModel):
    isolation_level: str


class ConcurrencyDemoRequest(BaseModel):
    demo_type: str
    isolation_level: str | None = None


class SimulateOfflineRequest(BaseModel):
    node_id: str
    reason: str = "Simulated node crash"
    sync_peers: bool = False


class SimulateOnlineRequest(BaseModel):
    node_id: str
    auto_recover: bool | None = None
    sync_peers: bool = False


class AutoRecoveryToggleRequest(BaseModel):
    enabled: bool


class IsolateNodeRequest(BaseModel):
    isolated: bool
    auto_recover: bool | None = None
    sync_peers: bool = True
    reason: str = "Simulated network isolation"


def _broadcast_node_simulation(
    node_id: str,
    *,
    offline: bool,
    reason: str = "Simulated node crash",
    auto_recover: bool | None = False,
) -> dict[str, bool]:
    """Best-effort broadcast so peer app processes mirror simulated offline/online state."""
    results: dict[str, bool] = {}
    if offline:
        endpoint = "/api/recovery/simulate-offline"
        payload = {
            "node_id": node_id,
            "reason": reason,
            "sync_peers": False,
        }
    else:
        endpoint = "/api/recovery/simulate-online"
        payload = {
            "node_id": node_id,
            "auto_recover": auto_recover,
            "sync_peers": False,
        }

    body = json.dumps(payload).encode("utf-8")
    for peer_id, base_url in PEER_APP_URLS.items():
        if peer_id == CURRENT_NODE:
            continue
        req = UrlRequest(
            f"{base_url}{endpoint}",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urlopen(req, timeout=2) as resp:
                results[peer_id] = 200 <= resp.status < 300
        except Exception:
            results[peer_id] = False
    return results


def _sync_isolation_to_peers(
    isolated: bool,
    reason: str = "Simulated network isolation",
    auto_recover: bool | None = False,
) -> dict[str, bool]:
    """Best-effort two-way sync so peer containers also block/unblock CURRENT_NODE."""
    return _broadcast_node_simulation(
        CURRENT_NODE,
        offline=isolated,
        reason=f"{reason} ({CURRENT_NODE} isolated)",
        auto_recover=auto_recover,
    )


def _format_peer_sync(results: dict[str, bool]) -> str:
    if not results:
        return ""
    ok = [p for p, synced in results.items() if synced]
    failed = [p for p, synced in results.items() if not synced]
    parts = []
    if ok:
        parts.append(f"Synced to {', '.join(ok)}")
    if failed:
        parts.append(f"could not reach {', '.join(failed)}")
    return f" ({'; '.join(parts)})."


def _safe_redirect_path(request: Request, fallback: str = "/") -> str:
    referer = request.headers.get("referer", "")
    if referer:
        parsed = urlsplit(referer)
        if parsed.path in ("/", "/transactions", "/recovery", "/reports"):
            return parsed.path
    return fallback


def _base_context(request: Request) -> dict:
    return {
        "request": request,
        "current_node": CURRENT_NODE,
        "current_node_label": NODE_CONFIGS[CURRENT_NODE]["label"],
        "app_env": APP_ENV,
        "node_health": recovery_service.get_cluster_health(),
        "is_isolated": recovery_service.is_node_isolated(CURRENT_NODE),
    }


@app.get("/", response_class=HTMLResponse)
def index_page(
    request: Request,
    q: str = "",
    store_id: str = "",
    page: int = 1,
    page_size: int = 25,
    local_only: bool = False,
    msg: str = "",
    error: str = "",
):
    ctx = _base_context(request)
    store_id_int = int(store_id) if store_id in ("1", "2") else None
    result = {
        "items": [],
        "total": 0,
        "page": page,
        "page_size": page_size,
        "total_pages": 1,
        "source_nodes": [],
    }
    err_msg = error

    try:
        result = payment_service.search_payments(
            query=q or None,
            store_id=store_id_int,
            page=page,
            page_size=page_size,
            local_only=local_only,
        )
    except Exception as exc:
        err_msg = str(exc)

    ctx.update(
        {
            "result": result,
            "q": q,
            "store_id": store_id,
            "local_only": local_only,
            "msg": msg,
            "error": err_msg,
        }
    )
    return templates.TemplateResponse(request, "index.html", ctx)


@app.get("/payments/new", response_class=HTMLResponse)
def new_payment_page(request: Request):
    ctx = _base_context(request)
    ctx.update(
        {
            "form_data": {
                "customer_name": "",
                "store_id": 1,
                "amount": "",
                "payment_date": datetime.now().strftime("%Y-%m-%dT%H:%M"),
            },
            "error": "",
        }
    )
    return templates.TemplateResponse(request, "new_payment.html", ctx)


@app.post("/payments")
def create_payment_form(
    request: Request,
    customer_name: str = Form(...),
    store_id: int = Form(...),
    amount: str = Form(...),
    payment_date: str = Form(""),
):
    try:
        res = payment_service.insert_payment(
            customer_name=customer_name,
            store_id=store_id,
            amount=amount,
            payment_date=payment_date or None,
        )
        pid = res["payment"]["payment_id"]
        nodes_text = ", ".join(res["written_nodes"])
        note = f"Payment #{pid} added (written to {nodes_text})."
        if res["failed_nodes"]:
            failed_text = ", ".join(res["failed_nodes"])
            note += f" Failed on: {failed_text}."
        return RedirectResponse(url=f"/?msg={quote_plus(note)}", status_code=303)
    except Exception as exc:
        ctx = _base_context(request)
        ctx.update(
            {
                "form_data": {
                    "customer_name": customer_name,
                    "store_id": store_id,
                    "amount": amount,
                    "payment_date": payment_date,
                },
                "error": str(exc),
            }
        )
        return templates.TemplateResponse(
            request, "new_payment.html", ctx, status_code=400
        )


@app.get("/payments/{payment_id}/edit", response_class=HTMLResponse)
def edit_payment_page(request: Request, payment_id: int):
    try:
        payment = payment_service.get_payment_by_id(payment_id)
    except Exception as exc:
        return RedirectResponse(
            url=f"/?error={quote_plus(str(exc))}", status_code=303
        )

    if payment is None:
        return RedirectResponse(
            url=f"/?error={quote_plus(f'Payment #{payment_id} not found.')}",
            status_code=303,
        )

    ctx = _base_context(request)
    ctx.update({"payment": payment, "error": ""})
    return templates.TemplateResponse(request, "edit_payment.html", ctx)


@app.post("/payments/{payment_id}")
def update_payment_form(
    request: Request,
    payment_id: int,
    customer_name: str = Form(...),
    amount: str = Form(...),
):
    try:
        res = payment_service.update_payment(
            payment_id=payment_id,
            customer_name=customer_name,
            amount=amount,
        )
        nodes_text = ", ".join(res["written_nodes"])
        note = f"Payment #{payment_id} updated (written to {nodes_text})."
        if res["failed_nodes"]:
            failed_text = ", ".join(res["failed_nodes"])
            note += f" Failed on: {failed_text}."
        return RedirectResponse(url=f"/?msg={quote_plus(note)}", status_code=303)
    except LookupError as exc:
        return RedirectResponse(
            url=f"/?error={quote_plus(str(exc))}", status_code=303
        )
    except Exception as exc:
        payment = None
        try:
            payment = payment_service.get_payment_by_id(payment_id)
        except Exception:
            pass
        if payment is None:
            payment = {
                "payment_id": payment_id,
                "customer_name": customer_name,
                "store_id": "",
                "amount": amount,
                "payment_date": "",
            }
        else:
            payment["customer_name"] = customer_name
            payment["amount"] = amount
        ctx = _base_context(request)
        ctx.update({"payment": payment, "error": str(exc)})
        return templates.TemplateResponse(
            request, "edit_payment.html", ctx, status_code=400
        )


@app.post("/payments/{payment_id}/delete")
def delete_payment_form(payment_id: int):
    try:
        res = payment_service.delete_payment(payment_id)
        nodes_text = ", ".join(res["written_nodes"])
        note = f"Payment #{payment_id} deleted (written to {nodes_text})."
        if res["failed_nodes"]:
            failed_text = ", ".join(res["failed_nodes"])
            note += f" Failed on: {failed_text}."
        return RedirectResponse(url=f"/?msg={quote_plus(note)}", status_code=303)
    except Exception as exc:
        return RedirectResponse(
            url=f"/?error={quote_plus(str(exc))}", status_code=303
        )


@app.get("/reports", response_class=HTMLResponse)
def reports_page(request: Request):
    ctx = _base_context(request)
    report = None
    error = ""
    try:
        report = payment_service.get_revenue_report()
    except Exception as exc:
        error = str(exc)

    ctx.update({"report": report, "error": error})
    return templates.TemplateResponse(request, "reports.html", ctx)


@app.get("/transactions", response_class=HTMLResponse)
def transactions_page(request: Request, msg: str = "", error: str = ""):
    ctx = _base_context(request)
    logs = tx_logger.list_entries()
    ctx.update(
        {
            "tx_logs": logs,
            "latest_tx": logs[0] if logs else None,
            "latest_demo": _last_anomaly_demo,
            "tx_events": event_logger.list_lines(limit=50),
            "isolation_level": replication_hook.get_isolation_level("WRITE"),
            "valid_isolation_levels": VALID_ISOLATION_LEVELS,
            "msg": msg,
            "error": error,
        }
    )
    return templates.TemplateResponse(request, "transactions.html", ctx)


@app.post("/transactions/concurrency-demo")
def run_concurrency_demo_form(demo_type: str = Form(...)):
    global _last_anomaly_demo
    try:
        result = anomaly_demo.run(demo_type)
        _last_anomaly_demo = result
        return RedirectResponse(
            url=f"/transactions?msg={quote_plus(result['summary'])}",
            status_code=303,
        )
    except Exception as exc:
        return RedirectResponse(
            url=f"/transactions?error={quote_plus(str(exc))}",
            status_code=303,
        )


@app.post("/api/transactions/concurrency-demo")
def api_run_concurrency_demo(payload: ConcurrencyDemoRequest):
    global _last_anomaly_demo
    try:
        result = anomaly_demo.run(
            payload.demo_type, isolation_level=payload.isolation_level
        )
        _last_anomaly_demo = result
        return result
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.post("/transactions/isolation-level")
def set_isolation_level_form(isolation_level: str = Form(...)):
    try:
        updated = replication_hook.set_isolation_level(isolation_level)
        return RedirectResponse(
            url=f"/transactions?msg={quote_plus(f'Isolation level set to {updated}.')}",
            status_code=303,
        )
    except ValueError as exc:
        return RedirectResponse(
            url=f"/transactions?error={quote_plus(str(exc))}",
            status_code=303,
        )


@app.post("/transactions/run")
def run_transaction_form(
    operation: str = Form(...),
    payment_id: int = Form(...),
    customer_name: str = Form(""),
    amount: str = Form(""),
):
    op = operation.strip().upper()
    try:
        if op == "READ":
            row = payment_service.get_payment_by_id(payment_id)
            if row is None:
                return RedirectResponse(
                    url=f"/transactions?error={quote_plus(f'Payment #{payment_id} not found.')}",
                    status_code=303,
                )
            return RedirectResponse(
                url=f"/transactions?msg={quote_plus(f'READ Payment #{payment_id} committed on {CURRENT_NODE}.')}",
                status_code=303,
            )
        elif op == "UPDATE":
            res = payment_service.update_payment(
                payment_id=payment_id,
                customer_name=customer_name,
                amount=amount,
            )
            nodes_text = ", ".join(res["written_nodes"])
            return RedirectResponse(
                url=f"/transactions?msg={quote_plus(f'UPDATE Payment #{payment_id} committed on {nodes_text}.')}",
                status_code=303,
            )
        elif op == "DELETE":
            res = payment_service.delete_payment(payment_id)
            nodes_text = ", ".join(res["written_nodes"])
            return RedirectResponse(
                url=f"/transactions?msg={quote_plus(f'DELETE Payment #{payment_id} committed on {nodes_text}.')}",
                status_code=303,
            )
        else:
            return RedirectResponse(
                url=f"/transactions?error={quote_plus(f'Unsupported operation: {op}')}",
                status_code=303,
            )
    except Exception as exc:
        return RedirectResponse(
            url=f"/transactions?error={quote_plus(str(exc))}",
            status_code=303,
        )


@app.post("/transactions/clear")
def clear_transactions_log():
    tx_logger.clear()
    event_logger.clear()
    return RedirectResponse(
        url=f"/transactions?msg={quote_plus('Transaction log cleared.')}",
        status_code=303,
    )


@app.get("/api/config/isolation-level")
def api_get_isolation_level():
    return {
        "current_node": CURRENT_NODE,
        "isolation_level": replication_hook.get_isolation_level("WRITE"),
        "valid_levels": list(VALID_ISOLATION_LEVELS),
    }


@app.post("/api/config/isolation-level")
def api_set_isolation_level(payload: IsolationLevelUpdate):
    try:
        updated = replication_hook.set_isolation_level(payload.isolation_level)
        return {
            "current_node": CURRENT_NODE,
            "isolation_level": updated,
        }
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.get("/api/tx-events")
def api_tx_events(limit: int = Query(default=100, ge=1, le=500)):
    return {
        "current_node": CURRENT_NODE,
        "isolation_level": replication_hook.get_isolation_level("WRITE"),
        "events": event_logger.list_events(limit=limit),
        "lines": event_logger.list_lines(limit=limit),
    }


@app.post("/api/tx-events/clear")
def api_clear_tx_events():
    event_logger.clear()
    return {"status": "cleared"}


@app.get("/api/transactions")
def api_list_transactions():
    return {
        "current_node": CURRENT_NODE,
        "transactions": tx_logger.list_entries(),
        "conflicts": conflict_resolver.list_conflicts(),
    }


@app.get("/api/replication-log")
def api_replication_log(
    node: str | None = Query(default=None),
    only_incomplete: bool = Query(default=False),
    limit: int = Query(default=100, ge=1, le=500),
):
    source_node = (node or CURRENT_NODE).strip().lower()
    if source_node not in NODE_CONFIGS:
        raise HTTPException(status_code=400, detail=f"Invalid node: {source_node}")
    try:
        if only_incomplete:
            entries = replication_log.get_incomplete_entries(source_node)
        else:
            entries = replication_log.list_entries(source_node, limit=limit)
        return {
            "source_node": source_node,
            "entries": entries,
        }
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.get("/recovery", response_class=HTMLResponse)
def recovery_page(request: Request, msg: str = "", error: str = ""):
    ctx = _base_context(request)
    ctx.update(
        {
            "status": recovery_service.get_status(),
            "node_labels": {
                node_id: cfg["label"] for node_id, cfg in NODE_CONFIGS.items()
            },
            "msg": msg,
            "error": error,
        }
    )
    return templates.TemplateResponse(request, "recovery.html", ctx)


@app.post("/recovery/simulate-offline")
def recovery_simulate_offline_form(
    node_id: str = Form(...),
    reason: str = Form("Simulated node crash"),
):
    try:
        res = recovery_service.simulate_node_offline(node_id, reason=reason)
        peer_sync = _broadcast_node_simulation(
            res["node_id"], offline=True, reason=res["reason"]
        )
        msg = (
            f"Simulated failure active on {res['node_id']} ({res['reason']})."
            f"{_format_peer_sync(peer_sync)}"
        )
        return RedirectResponse(url=f"/recovery?msg={quote_plus(msg)}", status_code=303)
    except ValueError as exc:
        return RedirectResponse(
            url=f"/recovery?error={quote_plus(str(exc))}", status_code=303
        )


@app.post("/recovery/simulate-online")
def recovery_simulate_online_form(
    node_id: str = Form(...),
    auto_recover: str = Form("true"),
):
    should_recover = auto_recover.strip().lower() in ("1", "true", "yes", "on")
    try:
        res = recovery_service.simulate_node_online(
            node_id, auto_recover=should_recover
        )
        peer_sync = _broadcast_node_simulation(
            res["node_id"], offline=False, auto_recover=False
        )
        if res["recovery"] is not None:
            rec = res["recovery"]
            msg = (
                f"{res['node_id']} is back online and recovered: "
                f"{rec['replayed_ok']} applied, {rec['replayed_skipped']} skipped, "
                f"{rec['replayed_failed']} failed."
            )
        else:
            msg = f"{res['node_id']} is back online (recovery not yet triggered)."
        msg += _format_peer_sync(peer_sync)
        return RedirectResponse(url=f"/recovery?msg={quote_plus(msg)}", status_code=303)
    except ValueError as exc:
        return RedirectResponse(
            url=f"/recovery?error={quote_plus(str(exc))}", status_code=303
        )


@app.post("/recovery/recover/{node_id}")
def recovery_replay_node_form(node_id: str):
    try:
        res = recovery_service.recover_node(node_id, trigger="manual")
        if res.error and res.found_entries == 0:
            return RedirectResponse(
                url=f"/recovery?error={quote_plus(res.error)}", status_code=303
            )
        msg = (
            f"Recovery replay on {res.recovered_node}: found {res.found_entries}, "
            f"applied {res.replayed_ok}, skipped {res.replayed_skipped}, "
            f"failed {res.replayed_failed}."
        )
        return RedirectResponse(url=f"/recovery?msg={quote_plus(msg)}", status_code=303)
    except ValueError as exc:
        return RedirectResponse(
            url=f"/recovery?error={quote_plus(str(exc))}", status_code=303
        )


@app.post("/recovery/recover-all")
def recovery_replay_all_form():
    results = recovery_service.recover_all_online_nodes(trigger="manual")
    total_ok = sum(r["replayed_ok"] for r in results.values())
    total_skipped = sum(r["replayed_skipped"] for r in results.values())
    total_failed = sum(r["replayed_failed"] for r in results.values())
    msg = (
        f"Recovered all online nodes ({', '.join(results.keys()) or 'none'}): "
        f"{total_ok} applied, {total_skipped} skipped, {total_failed} failed."
    )
    return RedirectResponse(url=f"/recovery?msg={quote_plus(msg)}", status_code=303)


@app.post("/recovery/auto-recovery")
def recovery_toggle_auto_form(enabled: str = Form(...)):
    flag = enabled.strip().lower() in ("1", "true", "yes", "on")
    updated = recovery_service.set_auto_recovery(flag)
    state_label = "ACTIVE" if updated else "PAUSED"
    msg = f"Background auto-recovery poller set to {state_label}."
    return RedirectResponse(url=f"/recovery?msg={quote_plus(msg)}", status_code=303)


@app.get("/api/recovery/status")
def api_recovery_status():
    return {
        "current_node": CURRENT_NODE,
        **recovery_service.get_status(),
    }


@app.post("/api/recovery/simulate-offline")
def api_recovery_simulate_offline(payload: SimulateOfflineRequest):
    try:
        res = recovery_service.simulate_node_offline(
            payload.node_id, reason=payload.reason
        )
        if payload.sync_peers:
            res["peer_sync"] = _broadcast_node_simulation(
                res["node_id"], offline=True, reason=res["reason"]
            )
        return res
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/recovery/simulate-online")
def api_recovery_simulate_online(payload: SimulateOnlineRequest):
    try:
        res = recovery_service.simulate_node_online(
            payload.node_id, auto_recover=payload.auto_recover
        )
        if payload.sync_peers:
            res["peer_sync"] = _broadcast_node_simulation(
                res["node_id"], offline=False, auto_recover=False
            )
        return res
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/recovery/recover/{node_id}")
def api_recovery_replay_node(node_id: str):
    try:
        return recovery_service.recover_node(node_id, trigger="manual").to_dict()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/recovery/recover-all")
def api_recovery_replay_all():
    return {
        "current_node": CURRENT_NODE,
        "results": recovery_service.recover_all_online_nodes(trigger="manual"),
    }


@app.post("/api/recovery/auto-recovery")
def api_recovery_toggle_auto(payload: AutoRecoveryToggleRequest):
    updated = recovery_service.set_auto_recovery(payload.enabled)
    return {
        "current_node": CURRENT_NODE,
        "auto_recovery_enabled": updated,
    }


@app.post("/api/recovery/poll")
def api_recovery_poll_now():
    return recovery_service.poll_once()


@app.post("/recovery/isolate")
def recovery_toggle_isolate_form(
    request: Request,
    isolated: str = Form(""),
    auto_recover: str = Form("true"),
):
    if isolated.strip() == "":
        target_isolated = not recovery_service.is_node_isolated(CURRENT_NODE)
    else:
        target_isolated = isolated.strip().lower() in ("1", "true", "yes", "on")

    should_recover = auto_recover.strip().lower() in ("1", "true", "yes", "on")
    target = _safe_redirect_path(request, fallback="/")

    if target_isolated:
        res = recovery_service.isolate_node(CURRENT_NODE)
        peer_sync = _sync_isolation_to_peers(True, reason=res["reason"])
        msg = (
            f"{CURRENT_NODE} is now ISOLATED from {', '.join(res['blocked_peers'])} "
            f"(local reads and writes remain active)."
            f"{_format_peer_sync(peer_sync)}"
        )
    else:
        res = recovery_service.reconnect_node(CURRENT_NODE, auto_recover=should_recover)
        peer_sync = _sync_isolation_to_peers(False, auto_recover=False)
        if should_recover and res["recovery"]:
            total_ok = sum(r["replayed_ok"] for r in res["recovery"].values())
            total_skipped = sum(r["replayed_skipped"] for r in res["recovery"].values())
            total_failed = sum(r["replayed_failed"] for r in res["recovery"].values())
            msg = (
                f"{CURRENT_NODE} reconnected and recovered: "
                f"{total_ok} applied, {total_skipped} skipped, {total_failed} failed."
            )
        else:
            msg = f"{CURRENT_NODE} reconnected to peer nodes."
        msg += _format_peer_sync(peer_sync)

    return RedirectResponse(url=f"{target}?msg={quote_plus(msg)}", status_code=303)


@app.post("/api/recovery/isolate")
def api_recovery_isolate(payload: IsolateNodeRequest):
    if payload.isolated:
        res = recovery_service.isolate_node(CURRENT_NODE, reason=payload.reason)
        peer_sync = (
            _sync_isolation_to_peers(True, reason=payload.reason)
            if payload.sync_peers
            else {}
        )
        return {**res, "peer_sync": peer_sync}

    res = recovery_service.reconnect_node(
        CURRENT_NODE, auto_recover=payload.auto_recover
    )
    peer_sync = (
        _sync_isolation_to_peers(False, auto_recover=False)
        if payload.sync_peers
        else {}
    )
    return {**res, "peer_sync": peer_sync}


@app.get("/health")
def health_check():
    return {
        "status": "ok",
        "current_node": CURRENT_NODE,
        "app_env": APP_ENV,
        "is_isolated": recovery_service.is_node_isolated(CURRENT_NODE),
        "nodes": recovery_service.get_cluster_health(),
        "auto_recovery_enabled": recovery_service.is_auto_recovery_enabled(),
    }


@app.get("/api/payments")
def api_search_payments(
    q: str | None = Query(default=None),
    store_id: int | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100),
    local_only: bool = Query(default=False),
):
    try:
        return payment_service.search_payments(
            query=q,
            store_id=store_id,
            page=page,
            page_size=page_size,
            local_only=local_only,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.get("/api/payments/{payment_id}")
def api_get_payment(payment_id: int):
    try:
        payment = payment_service.get_payment_by_id(payment_id)
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    if payment is None:
        raise HTTPException(status_code=404, detail=f"Payment {payment_id} not found.")
    return payment


@app.post("/api/payments", status_code=201)
def api_create_payment(payload: PaymentCreate):
    try:
        return payment_service.insert_payment(
            customer_name=payload.customer_name,
            store_id=payload.store_id,
            amount=payload.amount,
            payment_date=payload.payment_date,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.put("/api/payments/{payment_id}")
def api_update_payment(payment_id: int, payload: PaymentUpdate):
    try:
        return payment_service.update_payment(
            payment_id=payment_id,
            customer_name=payload.customer_name,
            amount=payload.amount,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.delete("/api/payments/{payment_id}")
def api_delete_payment(payment_id: int):
    try:
        return payment_service.delete_payment(payment_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.get("/api/reports")
def api_revenue_report():
    try:
        return payment_service.get_revenue_report()
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
