"""FastAPI application for Stream Steward — natively integrated with Tanukura Bento Suite."""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from tanukura_bento import (
    BENTO_PORTS,
    BentoAppManifest,
    BentoEvent,
    BentoEventBus,
    BentoRegistry,
    bento_lifespan,
    create_bento_router,
)

from stream_steward import __version__
from stream_steward.analyzer import analyze_stream_drift, run_sync_pipeline, scaffold_wrapper_contracts
from stream_steward.db import StewardStore
from stream_steward.logging_bus import clear_logs, get_logger, get_logs, set_verbose, setup_logging
from stream_steward.models import StewardOverview, TrackedStream, TriageClass

log = get_logger("api")
WEB_DIST_DIR = Path(__file__).resolve().parent / "web_dist"
DEFAULT_PORT = BENTO_PORTS["stream-steward"]


class SyncRequest(BaseModel):
    dry_run: bool = True


class ScaffoldRequest(BaseModel):
    force: bool = False


def build_manifest(host: str = "127.0.0.1", port: int = DEFAULT_PORT) -> BentoAppManifest:
    return BentoAppManifest(
        app_id="stream-steward",
        name="Stream Steward",
        version=__version__,
        tier="tier2_cartridge",
        status="experimental",
        sunset_date="2027-01-31",
        description="Agnostic 3-stage upstream drift analyzer and isolated worktree wrapper sync pipeliner.",
        base_url=f"http://{host}:{port}",
        port=port,
        provides=["streams.drift", "streams.triage", "streams.sync_pipeline"],
        consumes=["pr.reviews", "models.vault"],
        event_topics=["stream.drift_detected", "stream.sync_completed"],
        event_subscriptions=["pr.reviewed", "model.verified", "cluster.*"],
    )


def create_app(
    store: StewardStore | None = None,
    registry: BentoRegistry | None = None,
    event_bus: BentoEventBus | None = None,
    host: str = "127.0.0.1",
    port: int = DEFAULT_PORT,
    register_bento: bool = True,
) -> FastAPI:
    setup_logging(verbose=True)
    db = store or StewardStore()
    reg = registry or BentoRegistry()
    bus = event_bus or BentoEventBus(registry=reg)
    manifest = build_manifest(host=host, port=port)

    bento_inbox: list[dict[str, Any]] = []

    def _on_bento_event(evt: BentoEvent) -> None:
        log.info("Received Bento event %s from %s", evt.topic, evt.source_app)
        bento_inbox.append(evt.model_dump())
        if len(bento_inbox) > 100:
            del bento_inbox[:-100]

    @asynccontextmanager
    async def lifespan(app_inst: FastAPI):
        if register_bento:
            async with bento_lifespan(app_inst, manifest, registry=reg):
                log.info("Stream Steward registered with Tanukura Bento Suite on %s", manifest.base_url)
                yield
        else:
            yield

    app = FastAPI(title="Stream Steward", version=__version__, lifespan=lifespan)
    app.state.store = db
    app.state.registry = reg
    app.state.event_bus = bus
    app.state.manifest = manifest
    app.state.bento_inbox = bento_inbox

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Mount canonical /api/bento/* endpoints from tanukura-bento-suite
    app.include_router(create_bento_router(manifest, registry=reg, on_event=_on_bento_event))

    @app.get("/api/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "app": "stream-steward", "version": __version__}

    @app.get("/api/overview")
    def overview() -> dict[str, Any]:
        streams = db.list_streams()
        reports = db.list_reports(limit=30)
        syncs = db.list_sync_runs(limit=30)
        peers = [p.model_dump() for p in reg.discover_peers(verify_health=False, exclude_app_id=manifest.app_id)]
        counts = {
            "total": len(streams),
            "drifted": sum(1 for s in streams if s.classification in (TriageClass.BREAKING, TriageClass.NEW_FEATURE)),
            "breaking": sum(1 for s in streams if s.classification == TriageClass.BREAKING),
            "new_feature": sum(1 for s in streams if s.classification == TriageClass.NEW_FEATURE),
            "clean": sum(1 for s in streams if s.classification in (TriageClass.UP_TO_DATE, TriageClass.NO_OP)),
            "peers": len(peers),
        }
        return StewardOverview(
            settings=db.get_settings(),
            streams=streams,
            recent_reports=reports,
            recent_syncs=syncs,
            bento_peers=peers,
            counts=counts,
        ).model_dump()

    @app.get("/api/settings")
    def get_settings() -> dict[str, Any]:
        return db.get_settings().model_dump()

    @app.put("/api/settings")
    def update_settings(patch: dict[str, Any]) -> dict[str, Any]:
        return db.patch_settings(patch).model_dump()

    @app.get("/api/streams")
    def list_streams() -> list[dict[str, Any]]:
        return [s.model_dump() for s in db.list_streams()]

    @app.post("/api/streams")
    def upsert_stream(stream: TrackedStream) -> dict[str, Any]:
        saved = db.upsert_stream(stream)
        log.info("Saved tracked stream %s (%s)", saved.id, saved.name)
        return saved.model_dump()

    @app.delete("/api/streams/{stream_id}")
    def delete_stream(stream_id: str) -> dict[str, Any]:
        if not db.delete_stream(stream_id):
            raise HTTPException(status_code=404, detail="Stream not found")
        return {"deleted": stream_id}

    @app.post("/api/streams/{stream_id}/scaffold-contract")
    def scaffold_contract(stream_id: str, payload: ScaffoldRequest | None = None) -> dict[str, Any]:
        stream = db.get_stream(stream_id)
        if not stream:
            raise HTTPException(status_code=404, detail="Stream not found")
        try:
            res = scaffold_wrapper_contracts(stream, force=bool(payload and payload.force))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        if res.get("initial_sha") and not stream.pinned_sha:
            stream.pinned_sha = str(res["initial_sha"])
            db.upsert_stream(stream)
        return res

    @app.post("/api/streams/{stream_id}/analyze")
    def analyze_stream(stream_id: str, fetch: bool = False) -> dict[str, Any]:
        stream = db.get_stream(stream_id)
        if not stream:
            raise HTTPException(status_code=404, detail="Stream not found")
        settings = db.get_settings()
        updated, report = analyze_stream_drift(stream, settings=settings, fetch=fetch)
        db.upsert_stream(updated)
        db.record_report(report)

        if settings.publish_bento_events and report.classification in (TriageClass.BREAKING, TriageClass.NEW_FEATURE):
            bus.publish(
                "stream.drift_detected",
                source_app="stream-steward",
                payload={
                    "stream_id": updated.id,
                    "upstream_url": updated.upstream_url,
                    "commits_behind": report.commits_behind,
                    "classification": report.classification.value,
                    "surface_hits": report.surface_hits,
                    "summary": report.summary,
                },
                push_to_peers=True,
                async_push=True,
            )
        return {"stream": updated.model_dump(), "report": report.model_dump()}

    @app.post("/api/streams/{stream_id}/plan-sync")
    def plan_or_run_sync(stream_id: str, payload: SyncRequest | None = None) -> dict[str, Any]:
        stream = db.get_stream(stream_id)
        if not stream:
            raise HTTPException(status_code=404, detail="Stream not found")
        settings = db.get_settings()
        reports = db.list_reports(stream_id=stream_id, limit=1)
        latest_report = reports[0] if reports else None
        dry_run = True if payload is None else payload.dry_run
        run = run_sync_pipeline(stream, latest_report, settings=settings, dry_run=dry_run)
        db.record_sync_run(run)

        if not dry_run and settings.publish_bento_events:
            bus.publish(
                "stream.sync_completed",
                source_app="stream-steward",
                payload={
                    "stream_id": stream.id,
                    "branch_name": run.branch_name,
                    "from_sha": run.from_sha,
                    "to_sha": run.to_sha,
                    "status": run.status.value,
                    "tests_passed": run.tests_passed,
                },
                push_to_peers=True,
                async_push=True,
            )
        return run.model_dump()

    @app.get("/api/drift")
    def list_drift(stream_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        return [r.model_dump() for r in db.list_reports(stream_id=stream_id, limit=limit)]

    @app.get("/api/sync")
    def list_sync(stream_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        return [r.model_dump() for r in db.list_sync_runs(stream_id=stream_id, limit=limit)]

    @app.get("/api/logs")
    def logs_get(since_id: int = 0, level: str = "ALL", limit: int = 300) -> dict[str, Any]:
        return get_logs(since_id=since_id, level=level, limit=limit)

    @app.post("/api/logs/verbose")
    def logs_verbose(payload: dict[str, Any]) -> dict[str, Any]:
        return {"verbose": set_verbose(bool(payload.get("verbose", True)))}

    @app.post("/api/logs/clear")
    def logs_clear() -> dict[str, Any]:
        clear_logs()
        return {"ok": True}

    if WEB_DIST_DIR.exists() and (WEB_DIST_DIR / "index.html").exists():
        assets_dir = WEB_DIST_DIR / "assets"
        if assets_dir.exists():
            app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="assets")

        @app.get("/{full_path:path}")
        def serve_spa(full_path: str):
            if full_path.startswith("api/"):
                return JSONResponse({"detail": "Not found"}, status_code=404)
            candidate = WEB_DIST_DIR / full_path
            if full_path and candidate.is_file():
                return FileResponse(candidate)
            return FileResponse(WEB_DIST_DIR / "index.html")

    return app
