from datetime import datetime
from urllib.parse import quote_plus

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
    TX_LOG_FILE,
    VALID_ISOLATION_LEVELS,
)
from db.connection_manager import NodeConnectionManager
from services.conflict_resolver import LastWriterWinsResolver
from services.hooks import ConfigurableReplicationHook
from services.payment_service import PaymentService
from services.replication_log import ReplicationLogStore
from services.replicator import Replicator
from services.tx_event_log import TxEventLogger
from services.tx_logger import TransactionLogger
from services.write_path import WritePath
from sharding.router import ShardRouter

app = FastAPI(title="STADVDB MCO2 Store Payments")

app.mount("/static", StaticFiles(directory=str(BASE_DIR / "static")), name="static")
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))

conn_manager = NodeConnectionManager(NODE_CONFIGS)
router = ShardRouter()
tx_logger = TransactionLogger()
event_logger = TxEventLogger(log_file=TX_LOG_FILE or None)
replication_hook = ConfigurableReplicationHook(isolation_level=DB_ISOLATION_LEVEL)
conflict_resolver = LastWriterWinsResolver()
replication_log = ReplicationLogStore(conn_manager)
replicator = Replicator(
    conn_manager=conn_manager,
    router=router,
    conflict_resolver=conflict_resolver,
    replication_log=replication_log,
    event_logger=event_logger,
)
write_path = WritePath(
    conn_manager=conn_manager,
    router=router,
    current_node=CURRENT_NODE,
    replication_hook=replication_hook,
    replicator=replicator,
    event_logger=event_logger,
)
payment_service = PaymentService(
    conn_manager,
    router,
    CURRENT_NODE,
    replication_hook=replication_hook,
    tx_logger=tx_logger,
    write_path=write_path,
    event_logger=event_logger,
)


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


def _base_context(request: Request) -> dict:
    return {
        "request": request,
        "current_node": CURRENT_NODE,
        "current_node_label": NODE_CONFIGS[CURRENT_NODE]["label"],
        "app_env": APP_ENV,
        "node_health": conn_manager.check_health(),
    }


@app.get("/", response_class=HTMLResponse)
def index_page(
    request: Request,
    q: str = "",
    store_id: str = "",
    page: int = 1,
    page_size: int = 25,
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
        )
    except Exception as exc:
        err_msg = str(exc)

    ctx.update(
        {
            "result": result,
            "q": q,
            "store_id": store_id,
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
            "tx_events": event_logger.list_lines(limit=50),
            "isolation_level": replication_hook.get_isolation_level("WRITE"),
            "valid_isolation_levels": VALID_ISOLATION_LEVELS,
            "msg": msg,
            "error": error,
        }
    )
    return templates.TemplateResponse(request, "transactions.html", ctx)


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


@app.get("/health")
def health_check():
    return {
        "status": "ok",
        "current_node": CURRENT_NODE,
        "app_env": APP_ENV,
        "nodes": conn_manager.check_health(),
    }


@app.get("/api/payments")
def api_search_payments(
    q: str | None = Query(default=None),
    store_id: int | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100),
):
    try:
        return payment_service.search_payments(
            query=q, store_id=store_id, page=page, page_size=page_size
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
