"""
FastAPI Background Worker: pasangan Composite COG (T0 & T1) dari STAC API (AWS Earth Search).

Endpoints:
  GET  /health
  GET  /config
  GET  /jobs
  GET  /jobs/{job_id}
  POST /jobs/composite
  GET  /alerts
  GET  /alerts/{file_name}

Catatan keamanan & batas:
  - AOI dibatasi MAX_AOI_PIXELS (default 30 juta piksel 10 m) dan antrean dibatasi MAX_QUEUED_JOBS.
  - Bila env API_KEY terisi, semua endpoint /jobs* dan /alerts* wajib membawa header X-API-Key.
  - Metadata job (jobs.json) disimpan di JOBS_DIR (bukan di folder yang diekspor nginx); hanya hasil
    COG di OUT_DIR/jobs/<job_id>/ yang dilayani lewat /exports/jobs/<job_id>/.
"""

from __future__ import annotations

import hmac
import json
import os
import re
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Tuple

from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from rasterio.warp import transform_geom
from shapely.geometry import mapping, shape
from shapely.geometry.base import BaseGeometry
from shapely.ops import unary_union

from download_sentinel_cog import (
    BAND_TO_ASSET,
    DEFAULT_BANDS,
    BBox,
    assert_aoi_size,
    build_composite_item,
    choose_strip_rows,
    collection_ids,
    ensure_collection,
    extend_collection_extent,
    find_candidates,
    grid_bbox_4326,
    grid_for_bbox,
    io_workers,
    local_stac_url,
    max_aoi_pixels,
    normalize_bands,
    open_catalog,
    parse_date,
    peak_rss_mb,
    public_url_for,
    publish_stac_item,
    rank_candidates,
    reflectance_composite,
    register_scene_row,
    resolve_cloud_mask,
    slugify,
    upload_to_minio,
    validate_bbox,
    write_composite_cog,
)

load_dotenv()

OUT_ROOT = Path(os.getenv("OUT_DIR", "/data/output"))
JOBS_OUTPUT_ROOT = OUT_ROOT / "jobs"
TERMINAL = ("completed", "failed")
ALERT_FILE_RE = re.compile(r"^(?P<aoi>[A-Za-z0-9._-]+)_deforestation_alerts\.geojson$")

API_KEY = os.getenv("API_KEY", "").strip()
MAX_WORKERS = max(1, int(os.getenv("API_MAX_WORKERS", "1") or 1))
MAX_QUEUED_JOBS = max(1, int(os.getenv("MAX_QUEUED_JOBS", "5") or 5))


def _jobs_meta_dir() -> Path:
    for candidate in (Path(os.getenv("JOBS_DIR", "/data/jobs")), Path(tempfile.gettempdir()) / "deforest-jobs"):
        try:
            candidate.mkdir(parents=True, exist_ok=True)
            (candidate / ".write-test").touch()
            (candidate / ".write-test").unlink()
            return candidate
        except OSError:
            continue
    return Path(tempfile.gettempdir())


JOBS_FILE = _jobs_meta_dir() / "jobs.json"
try:
    JOBS_OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)
except OSError:
    pass

app = FastAPI(title="Deforest Composite Generator API", version="2.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

executor = ThreadPoolExecutor(max_workers=MAX_WORKERS)
jobs_lock = threading.Lock()
jobs_store: Dict[str, dict] = {}


def _load_jobs() -> None:
    if not JOBS_FILE.exists():
        return
    try:
        data = json.loads(JOBS_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return
    if not isinstance(data, dict):
        return
    for job_id, record in data.items():
        if not isinstance(record, dict):
            continue
        if record.get("status") not in TERMINAL:
            record["status"] = "failed"
            record["error"] = "Worker berhenti/restart saat job berjalan; silakan jalankan ulang."
            record["step_message"] = record["error"]
        jobs_store[job_id] = record


def _save_jobs() -> None:
    JOBS_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = JOBS_FILE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(jobs_store, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, JOBS_FILE)


def _update_job(job_id: str, **fields) -> None:
    with jobs_lock:
        if job_id in jobs_store:
            jobs_store[job_id].update(fields)
            jobs_store[job_id]["updated_at"] = datetime.now(timezone.utc).isoformat()
            _save_jobs()


_load_jobs()


def _authorize(api_key: Optional[str]) -> None:
    if API_KEY and not hmac.compare_digest((api_key or "").strip(), API_KEY):
        raise HTTPException(status_code=401, detail="API key tidak valid (header X-API-Key).")


class CompositeJobRequest(BaseModel):
    job_name: str = Field(default="aoi-sample", max_length=64)
    bbox: Optional[List[float]] = Field(default=None, description="[min_lon, min_lat, max_lon, max_lat]")
    geojson: Optional[Dict[str, Any]] = Field(default=None, description="GeoJSON Feature/FeatureCollection/Geometry")
    t0_start: str = Field(default="2021-01-01")
    t0_end: str = Field(default="2022-12-31")
    t1_start: str = Field(default="2025-01-01")
    t1_end: str = Field(default="2025-12-31")
    bands: List[str] = Field(default=list(DEFAULT_BANDS))
    max_cloud: float = Field(default=30.0, ge=1.0, le=100.0)
    scenes_per_period: int = Field(default=4, ge=1, le=10)
    cloud_buffer_px: int = Field(default=5, ge=0, le=15)
    cloud_mask_mode: Literal["scl_cloud_prob", "scl_only", "s2cloudless"] = Field(default="scl_cloud_prob")
    cloud_prob_threshold: int = Field(default=20, ge=5, le=90)
    scale_mode: Literal["uint16", "float32"] = Field(default="uint16")
    publish_stac: bool = Field(default=True)


def _geometry_from_geojson(g: Dict[str, Any]) -> BaseGeometry:
    gtype = g.get("type") if isinstance(g, dict) else None
    try:
        if gtype == "FeatureCollection":
            geoms = [shape(f["geometry"]) for f in g.get("features") or [] if isinstance(f, dict) and f.get("geometry")]
            if not geoms:
                raise ValueError("GeoJSON FeatureCollection tidak memiliki geometry.")
            return unary_union(geoms)
        if gtype == "Feature":
            return shape(g["geometry"])
        if gtype in ("Polygon", "MultiPolygon"):
            return shape(g)
    except ValueError:
        raise
    except Exception as exc:
        raise ValueError(f"GeoJSON tidak valid: {type(exc).__name__}: {exc}") from exc
    raise ValueError(f"GeoJSON tidak didukung (type={gtype}). Kirim Polygon/MultiPolygon/Feature/FeatureCollection.")


def _extract_aoi(req: CompositeJobRequest) -> Tuple[BBox, Optional[dict]]:
    if req.geojson:
        merged = _geometry_from_geojson(req.geojson)
        if not isinstance(merged, BaseGeometry) or merged.is_empty or merged.geom_type not in ("Polygon", "MultiPolygon"):
            raise ValueError("AOI harus berupa Polygon atau MultiPolygon yang tidak kosong.")
        if not merged.is_valid:
            merged = merged.buffer(0)
        if merged.is_empty:
            raise ValueError("Geometri AOI tidak valid.")
        minx, miny, maxx, maxy = merged.bounds
        return validate_bbox((minx, miny, maxx, maxy)), mapping(merged)

    if req.bbox and len(req.bbox) == 4:
        return validate_bbox(tuple(float(v) for v in req.bbox)), None

    raise ValueError("Harus menyertakan bbox atau geojson.")


def _validate_request(req: CompositeJobRequest) -> Tuple[BBox, Optional[dict], List[str]]:
    bbox, aoi_geom = _extract_aoi(req)
    assert_aoi_size(bbox)
    bands = normalize_bands(req.bands)
    for label, start, end in (("T0", req.t0_start, req.t0_end), ("T1", req.t1_start, req.t1_end)):
        if parse_date(end, f"{label} selesai") < parse_date(start, f"{label} mulai"):
            raise ValueError(f"Rentang tanggal {label} tidak valid: selesai lebih awal dari mulai.")
    return bbox, aoi_geom, bands


def _run_composite_job(job_id: str, req: CompositeJobRequest) -> None:
    t_start = time.perf_counter()
    notes: List[str] = []
    try:
        slug = slugify(req.job_name)
        bbox, aoi_geom, bands = _validate_request(req)
        stac_url = local_stac_url()
        composites_collection = collection_ids()["composites"]

        _update_job(job_id, status="searching", progress_pct=5, step_message="Mencari scene Sentinel-2 di STAC API...")
        catalog = open_catalog()
        wanted = max(req.scenes_per_period * 4, req.scenes_per_period + 3)
        found = {
            "t0": find_candidates(catalog, bbox, req.t0_start, req.t0_end, req.max_cloud, wanted),
            "t1": find_candidates(catalog, bbox, req.t1_start, req.t1_end, req.max_cloud, wanted),
        }
        if not found["t0"].items or not found["t1"].items:
            raise RuntimeError(
                f"Scene tidak cukup (T0={len(found['t0'].items)}, T1={len(found['t1'].items)}). "
                "Perluas tanggal atau naikkan max_cloud."
            )
        anchor = next((item for item in found["t0"].items + found["t1"].items if "red" in (item.assets or {})), None)
        if anchor is None:
            raise RuntimeError("Tidak ada scene dengan band B04 (anchor grid).")
        grid = grid_for_bbox(anchor.assets["red"].href, bbox)
        crs, transform, height, width = grid
        if height * width > max_aoi_pixels():
            raise RuntimeError(f"AOI terlalu besar: grid {width}x{height} px melebihi batas {max_aoi_pixels()} piksel.")
        for label in ("t0", "t1"):
            if found[label].duplicates:
                notes.append(f"{label.upper()}: {found[label].duplicates} duplikat akuisisi dilewati.")
        clip_geom = transform_geom("EPSG:4326", crs, aoi_geom) if aoi_geom is not None else None
        if req.publish_stac:
            ensure_collection("composites", stac_url, grid_bbox_4326(grid))

        results: Dict[str, dict] = {}
        with ThreadPoolExecutor(max_workers=io_workers()) as pool:
            _update_job(job_id, progress_pct=10, step_message="Menilai kandidat scene di atas AOI (piksel valid)...")
            scenes = {
                "t0": rank_candidates(found["t0"].items, bands, grid, req.scenes_per_period, pool, notes=notes),
                "t1": rank_candidates(found["t1"].items, bands, grid, req.scenes_per_period, pool, notes=notes),
            }
            if not scenes["t0"] or not scenes["t1"]:
                raise RuntimeError("Tidak ada scene dengan band yang dibutuhkan. " + " ".join(notes))
            mode_used = resolve_cloud_mask(
                scenes, req.cloud_mask_mode, grid, req.cloud_prob_threshold, pool, notes,
                on_scene=lambda scene: _update_job(
                    job_id, step_message=f"Menjalankan s2cloudless untuk {scene.id}..."
                ),
            )
            if mode_used != req.cloud_mask_mode:
                notes.append(f"Cloud mask '{req.cloud_mask_mode}' tidak tersedia penuh; job memakai '{mode_used}'.")
            _update_job(
                job_id, cloud_mask_mode_used=mode_used, grid_px=[width, height],
                t0_scenes=[s.id for s in scenes["t0"]], t1_scenes=[s.id for s in scenes["t1"]],
            )
            strip_rows = choose_strip_rows(height, width, req.scenes_per_period * (len(bands) + 2))

            for label, status, base_pct in (("t0", "building_t0", 15), ("t1", "building_t1", 50)):
                n_scenes = len(scenes[label])
                _update_job(
                    job_id, status=status, progress_pct=base_pct,
                    step_message=f"Streaming & composite {label.upper()} ({n_scenes} scene, {len(bands)} band)...",
                )

                def on_strip(done: int, total: int, label=label, base_pct=base_pct, n_scenes=n_scenes) -> None:
                    _update_job(
                        job_id, progress_pct=base_pct + int((done / total) * 28),
                        step_message=f"{label.upper()}: strip {done}/{total} selesai ({n_scenes} scene, {len(bands)} band)",
                    )

                path = JOBS_OUTPUT_ROOT / job_id / f"{slug}_{label}_composite.tif"
                stats = write_composite_cog(
                    path, bands, grid,
                    reflectance_composite(
                        scenes[label], grid, bands, req.cloud_prob_threshold, req.cloud_buffer_px,
                        pool, strip_rows, on_strip,
                    ),
                    req.scale_mode, clip_geom, io_workers(),
                )
                results[label] = {"path": path, "stats": stats}

        outputs: Dict[str, Any] = {}
        stac_ids: List[str] = []
        if req.publish_stac:
            _update_job(job_id, status="uploading", progress_pct=93, step_message="Upload ke MinIO & publish ke pgSTAC...")
        for label, period_end in (("t0", req.t0_end), ("t1", req.t1_end)):
            path, stats = results[label]["path"], results[label]["stats"]
            outputs.update({
                f"{label}_url": f"/exports/jobs/{job_id}/{path.name}",
                f"{label}_size_mb": round(stats["size_bytes"] / (1024 * 1024), 2),
                f"{label}_valid_pct": stats["valid_percent"],
                f"{label}_ndvi_mean": (stats["ndvi"] or {}).get("mean"),
            })
            if not req.publish_stac:
                continue
            item_id = f"{slug}-{label}-{parse_date(period_end, 'selesai').isoformat()}"
            s3_uri = upload_to_minio(path, f"composites/{item_id}.tif")
            item = build_composite_item(
                item_id=item_id, collection_id=composites_collection, grid=grid,
                scenes={
                    "t0": scenes["t0"],
                    "t1": scenes["t1"],
                }[label],
                bands=bands, scale_mode=req.scale_mode, stats=stats, s3_uri=s3_uri,
                public_href=public_url_for(path),
                parameters={
                    "period": [req.t0_start, req.t0_end] if label == "t0" else [req.t1_start, req.t1_end],
                    "max_cloud": req.max_cloud,
                    "scenes_per_period": req.scenes_per_period,
                    "cloud_mask_mode_requested": req.cloud_mask_mode,
                    "cloud_mask_mode": mode_used,
                    "cloud_prob_threshold": req.cloud_prob_threshold,
                    "cloud_buffer_px": req.cloud_buffer_px,
                    "io_workers": io_workers(),
                    "search_order": found[label].method,
                },
            )
            register_scene_row(
                item_id=item_id, collection=composites_collection,
                acquired_at=item["properties"]["datetime"], cloud_cover=item["properties"].get("eo:cloud_cover"),
                ndvi_mean=(stats["ndvi"] or {}).get("mean"), s3_uri=s3_uri,
                size_bytes=stats["size_bytes"], elapsed_seconds=round(time.perf_counter() - t_start, 2),
                bbox_4326=tuple(item["bbox"]),
            )
            publish_stac_item(stac_url, item)
            extend_collection_extent(
                stac_url, composites_collection, tuple(item["bbox"]),
                item["properties"]["start_datetime"] or item["properties"]["datetime"],
                item["properties"]["end_datetime"] or item["properties"]["datetime"],
            )
            stac_ids.append(item_id)
        outputs["stac_ids"] = stac_ids

        elapsed = round(time.perf_counter() - t_start, 2)
        _update_job(
            job_id,
            status="completed",
            progress_pct=100,
            step_message=f"Selesai dalam {elapsed}s!",
            elapsed_seconds=elapsed,
            peak_rss_mb=peak_rss_mb(),
            outputs=outputs,
            warnings=notes,
        )
    except Exception as exc:
        _update_job(
            job_id,
            status="failed",
            step_message=f"Gagal: {exc}",
            error=str(exc),
            elapsed_seconds=round(time.perf_counter() - t_start, 2),
            warnings=notes,
        )


@app.get("/health")
def health():
    return {"status": "ok", "jobs_count": len(jobs_store)}


@app.get("/config")
def config():
    return {
        "api_key_required": bool(API_KEY),
        "max_aoi_pixels": max_aoi_pixels(),
        "max_queued_jobs": MAX_QUEUED_JOBS,
        "max_workers": MAX_WORKERS,
        "io_workers": io_workers(),
        "bands": sorted(BAND_TO_ASSET),
        "upstream_collection": os.getenv("STAC_COLLECTION", "sentinel-2-c1-l2a"),
    }


@app.get("/jobs")
def list_jobs(x_api_key: Optional[str] = Header(default=None, alias="X-API-Key")):
    _authorize(x_api_key)
    with jobs_lock:
        items = list(jobs_store.values())
    items.sort(key=lambda j: j.get("created_at", ""), reverse=True)
    return {"jobs": items[:30], "queued": sum(1 for j in items if j.get("status") not in TERMINAL)}


@app.get("/jobs/{job_id}")
def get_job(job_id: str, x_api_key: Optional[str] = Header(default=None, alias="X-API-Key")):
    _authorize(x_api_key)
    with jobs_lock:
        job = jobs_store.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job tidak ditemukan")
    return job


@app.post("/jobs/composite", status_code=202)
def create_composite_job(req: CompositeJobRequest, x_api_key: Optional[str] = Header(default=None, alias="X-API-Key")):
    _authorize(x_api_key)
    try:
        bbox, _, bands = _validate_request(req)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))

    with jobs_lock:
        active = sum(1 for j in jobs_store.values() if j.get("status") not in TERMINAL)
        if active >= MAX_QUEUED_JOBS:
            raise HTTPException(status_code=429, detail=f"Antrean penuh ({active} job aktif, batas {MAX_QUEUED_JOBS}). Coba lagi nanti.")
        job_id = uuid.uuid4().hex[:10]
        now = datetime.now(timezone.utc).isoformat()
        record = {
            "job_id": job_id,
            "job_name": req.job_name,
            "status": "queued",
            "progress_pct": 0,
            "step_message": "Antri di background worker...",
            "bbox": list(bbox),
            "bands": bands,
            "scale_mode": req.scale_mode,
            "cloud_mask_mode": req.cloud_mask_mode,
            "t0_range": f"{req.t0_start} s/d {req.t0_end}",
            "t1_range": f"{req.t1_start} s/d {req.t1_end}",
            "created_at": now,
            "updated_at": now,
            "outputs": None,
            "error": None,
            "warnings": [],
        }
        jobs_store[job_id] = record
        _save_jobs()

    executor.submit(_run_composite_job, job_id, req)
    return record


def _alert_summary(path: Path) -> Optional[dict]:
    match = ALERT_FILE_RE.match(path.name)
    if not match:
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    features = data.get("features") or []
    dates = sorted({str((f.get("properties") or {}).get("detected_date")) for f in features if (f.get("properties") or {}).get("detected_date")})
    return {
        "file": path.name,
        "aoi_name": match.group("aoi"),
        "features": len(features),
        "total_ha": round(sum(float((f.get("properties") or {}).get("area_ha") or 0.0) for f in features), 2),
        "detected_date": dates[-1] if dates else None,
        "modified_at": datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat(),
        "size_bytes": path.stat().st_size,
    }


@app.get("/alerts")
def list_alerts(x_api_key: Optional[str] = Header(default=None, alias="X-API-Key")):
    _authorize(x_api_key)
    summaries = [s for s in (_alert_summary(p) for p in OUT_ROOT.glob("*_deforestation_alerts.geojson")) if s]
    summaries.sort(key=lambda s: s["modified_at"], reverse=True)
    return {"alerts": summaries}


@app.get("/alerts/{file_name}")
def get_alerts(file_name: str, x_api_key: Optional[str] = Header(default=None, alias="X-API-Key")):
    _authorize(x_api_key)
    if not ALERT_FILE_RE.match(file_name):
        raise HTTPException(status_code=404, detail="File tidak ditemukan")
    path = OUT_ROOT / file_name
    if not path.is_file() or path.resolve().parent != OUT_ROOT.resolve():
        raise HTTPException(status_code=404, detail="File tidak ditemukan")
    return FileResponse(path, media_type="application/geo+json", filename=file_name)
