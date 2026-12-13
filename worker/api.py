"""
FastAPI Async Background Worker untuk generate sepasang Multi-Band Composite COG (T0 & T1)
dari STAC API (AWS Earth Search, tanpa GEE & tanpa GCS).

Endpoints:
  GET  /health
  GET  /jobs
  GET  /jobs/{job_id}
  POST /jobs/composite
"""

from __future__ import annotations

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

import numpy as np
import rasterio
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from numpy.lib.stride_tricks import sliding_window_view
from pydantic import BaseModel, Field
from pystac_client import Client
from rasterio.enums import Resampling
from rasterio.features import geometry_mask
from rasterio.warp import transform_bounds, transform_geom
from rasterio.windows import from_bounds
from rio_cogeo.cogeo import cog_translate
from rio_cogeo.profiles import cog_profiles
from shapely.geometry import mapping, shape
from shapely.ops import unary_union

from download_sentinel_cog import (
    _get_scale_offset,
    _http_json,
    ensure_stac_collection,
    upload_to_minio,
)

load_dotenv()

BAND_TO_ASSET = {
    "B02": ("blue", "B02_Blue"),
    "B03": ("green", "B03_Green"),
    "B04": ("red", "B04_Red"),
    "B05": ("rededge1", "B05_RedEdge1"),
    "B06": ("rededge2", "B06_RedEdge2"),
    "B07": ("rededge3", "B07_RedEdge3"),
    "B08": ("nir", "B08_NIR"),
    "B8A": ("nir08", "B8A_NIR08"),
    "B11": ("swir16", "B11_SWIR16"),
    "B12": ("swir22", "B12_SWIR22"),
}

CLOUD_SHADOW_SCL = (3, 8, 9, 10)
ALWAYS_INVALID_SCL = (0, 1, 2, 11)

OUT_ROOT = Path(os.getenv("OUT_DIR", "/data/output"))
JOBS_ROOT = OUT_ROOT / "jobs"
JOBS_FILE = JOBS_ROOT / "jobs.json"
JOBS_ROOT.mkdir(parents=True, exist_ok=True)

app = FastAPI(title="Deforest Composite Generator API", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

MAX_WORKERS = int(os.getenv("API_MAX_WORKERS", "1"))
executor = ThreadPoolExecutor(max_workers=MAX_WORKERS)
jobs_lock = threading.Lock()
jobs_store: Dict[str, dict] = {}


def _load_jobs() -> None:
    if JOBS_FILE.exists():
        try:
            data = json.loads(JOBS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                jobs_store.update(data)
        except Exception:
            pass


def _save_jobs() -> None:
    JOBS_ROOT.mkdir(parents=True, exist_ok=True)
    JOBS_FILE.write_text(json.dumps(jobs_store, indent=2), encoding="utf-8")


def _update_job(job_id: str, **fields) -> None:
    with jobs_lock:
        if job_id in jobs_store:
            jobs_store[job_id].update(fields)
            jobs_store[job_id]["updated_at"] = datetime.now(timezone.utc).isoformat()
            _save_jobs()


_load_jobs()


class CompositeJobRequest(BaseModel):
    job_name: str = Field(default="aoi-sample", max_length=64)
    bbox: Optional[List[float]] = Field(default=None, description="[min_lon, min_lat, max_lon, max_lat]")
    geojson: Optional[Dict[str, Any]] = Field(default=None, description="GeoJSON Feature/FeatureCollection/Geometry")
    t0_start: str = Field(default="2021-01-01")
    t0_end: str = Field(default="2022-12-31")
    t1_start: str = Field(default="2025-01-01")
    t1_end: str = Field(default="2025-12-31")
    bands: List[str] = Field(default=["B02", "B03", "B04", "B08", "B11", "B12"])
    max_cloud: float = Field(default=30.0, ge=1.0, le=100.0)
    scenes_per_period: int = Field(default=4, ge=1, le=10)
    cloud_buffer_px: int = Field(default=5, ge=0, le=15)
    cloud_mask_mode: Literal["scl_cloud_prob", "scl_only", "s2cloudless"] = Field(default="scl_cloud_prob")
    cloud_prob_threshold: int = Field(default=20, ge=5, le=90)
    scale_mode: Literal["uint16", "float32"] = Field(default="uint16")
    publish_stac: bool = Field(default=True)


def _slugify(name: str) -> str:
    clean = re.sub(r"[^a-zA-Z0-9_-]+", "-", name.strip()).strip("-")
    return clean.lower()[:48] or "aoi-sample"


def _extract_aoi(req: CompositeJobRequest) -> Tuple[Tuple[float, float, float, float], Optional[dict]]:
    if req.geojson:
        g = req.geojson
        gtype = g.get("type")
        if gtype == "FeatureCollection":
            geoms = [shape(f["geometry"]) for f in g.get("features", []) if f.get("geometry")]
            if not geoms:
                raise ValueError("GeoJSON FeatureCollection tidak memiliki geometry.")
            merged = unary_union(geoms)
        elif gtype == "Feature":
            merged = shape(g["geometry"])
        else:
            merged = shape(g)
        minx, miny, maxx, maxy = merged.bounds
        return (minx, miny, maxx, maxy), mapping(merged)

    if req.bbox and len(req.bbox) == 4:
        minx, miny, maxx, maxy = [float(v) for v in req.bbox]
        if minx >= maxx or miny >= maxy:
            raise ValueError("BBOX tidak valid: min harus lebih kecil dari max.")
        return (minx, miny, maxx, maxy), None

    raise ValueError("Harus menyertakan bbox atau geojson.")


def _binary_dilate(mask: np.ndarray, radius: int) -> np.ndarray:
    if radius <= 0:
        return mask
    k = 2 * radius + 1
    padded = np.pad(mask.astype(bool), radius, mode="constant", constant_values=False)
    return sliding_window_view(padded, (k, k)).any(axis=(-2, -1))


def _read_asset_band(asset, bbox_4326: Tuple[float, float, float, float], target_shape=None, resampling=Resampling.bilinear):
    with rasterio.Env(
        GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",
        GDAL_HTTP_MERGE_CONSECUTIVE_RANGES="YES",
        CPL_VSIL_CURL_ALLOWED_EXTENSIONS=".tif,.tiff",
    ):
        with rasterio.open(asset.href) as src:
            bounds_crs = transform_bounds("EPSG:4326", src.crs, *bbox_4326, densify_pts=21)
            win = from_bounds(*bounds_crs, transform=src.transform).round_offsets().round_lengths()
            if target_shape is None:
                raw = src.read(1, window=win, boundless=True, fill_value=0)
                return raw, (src.crs, src.window_transform(win), raw.shape)
            raw = src.read(1, window=win, out_shape=target_shape, resampling=resampling, boundless=True, fill_value=0)
            return raw, None


def _compute_s2cloudless_mask(item, bbox_4326, target_shape, threshold_pct: int) -> Optional[np.ndarray]:
    """Jalankan s2cloudless (LightGBM) pada 10 band Sentinel-2 (B10 diisi 0 untuk L2A)."""
    try:
        from s2cloudless import S2PixelCloudDetector
    except ImportError:
        return None

    # Urutan band wajib s2cloudless: B01, B02, B04, B05, B08, B8A, B09, B10, B11, B12
    s2c_assets = ["coastal", "blue", "red", "rededge1", "nir", "nir08", "nir09", None, "swir16", "swir22"]
    h, w = target_shape
    # Downsample ke maks ~512px untuk hemat RAM & cepat di CPU VPS
    scale_factor = max(1, int(max(h, w) / 512))
    dh, dw = max(1, h // scale_factor), max(1, w // scale_factor)

    stack = np.zeros((1, dh, dw, len(s2c_assets)), dtype=np.float32)
    for i, akey in enumerate(s2c_assets):
        if akey is None or akey not in item.assets:
            continue
        raw, _ = _read_asset_band(item.assets[akey], bbox_4326, target_shape=(dh, dw), resampling=Resampling.bilinear)
        scale, offset = _get_scale_offset(item.assets[akey])
        stack[0, :, :, i] = np.clip(raw.astype(np.float32) * scale + offset, 0.0, 1.0)

    detector = S2PixelCloudDetector(threshold=threshold_pct / 100.0, average_over=2, dilation_size=1, all_bands=False)
    # all_bands=False expects 10 bands (B01,B02,B04,B05,B08,B8A,B09,B10,B11,B12)
    mask_small = detector.get_cloud_masks(stack)[0].astype(bool)

    # Upsample nearest-neighbor kembali ke ukuran target_shape
    row_idx = (np.arange(h) * dh // h).clip(0, dh - 1)
    col_idx = (np.arange(w) * dw // w).clip(0, dw - 1)
    return mask_small[np.ix_(row_idx, col_idx)]


def _build_period_composite(
    items: List,
    bands: List[str],
    bbox_4326: Tuple[float, float, float, float],
    cloud_buffer_px: int,
    cloud_mask_mode: str = "scl_cloud_prob",
    cloud_prob_threshold: int = 20,
    ref_grid=None,
    on_scene_cb=None,
):
    per_band_stacks: Dict[str, List[np.ndarray]] = {b: [] for b in bands}

    for idx, item in enumerate(items, start=1):
        if on_scene_cb:
            on_scene_cb(idx, len(items), item.id)

        # Pastikan grid referensi pakai band 10m (red jika ada, else band pertama)
        anchor_code = "B04" if "B04" in bands else bands[0]
        anchor_asset_key = BAND_TO_ASSET[anchor_code][0]

        if ref_grid is None:
            anchor_raw, ref_grid = _read_asset_band(item.assets[anchor_asset_key], bbox_4326, target_shape=None)
        else:
            anchor_raw, _ = _read_asset_band(
                item.assets[anchor_asset_key], bbox_4326, target_shape=ref_grid[2], resampling=Resampling.bilinear
            )

        target_shape = ref_grid[2]
        scl_raw, _ = _read_asset_band(item.assets["scl"], bbox_4326, target_shape=target_shape, resampling=Resampling.nearest)

        cloud_core = np.isin(scl_raw, CLOUD_SHADOW_SCL)

        if cloud_mask_mode == "scl_cloud_prob" and "cloud" in item.assets:
            cld_raw, _ = _read_asset_band(item.assets["cloud"], bbox_4326, target_shape=target_shape, resampling=Resampling.bilinear)
            cloud_core = cloud_core | (cld_raw > cloud_prob_threshold)
        elif cloud_mask_mode == "s2cloudless":
            s2c_mask = _compute_s2cloudless_mask(item, bbox_4326, target_shape, cloud_prob_threshold)
            if s2c_mask is not None:
                cloud_core = cloud_core | s2c_mask
            elif "cloud" in item.assets:
                cld_raw, _ = _read_asset_band(item.assets["cloud"], bbox_4326, target_shape=target_shape, resampling=Resampling.bilinear)
                cloud_core = cloud_core | (cld_raw > cloud_prob_threshold)

        cloud_buf = _binary_dilate(cloud_core, cloud_buffer_px)
        invalid_base = cloud_buf | np.isin(scl_raw, ALWAYS_INVALID_SCL) | (anchor_raw == 0)

        for bcode in bands:
            asset_key = BAND_TO_ASSET[bcode][0]
            if bcode == anchor_code:
                raw = anchor_raw
            else:
                raw, _ = _read_asset_band(item.assets[asset_key], bbox_4326, target_shape=target_shape, resampling=Resampling.bilinear)

            scale, offset = _get_scale_offset(item.assets[asset_key])
            # Harmonisasi PB 04.00+ (offset -0.1) ke [0.0001, 1.0]
            refl = np.clip(raw.astype(np.float32) * scale + offset, 0.0001, 1.0)
            refl[invalid_base | (raw == 0)] = np.nan
            per_band_stacks[bcode].append(refl)

    composites = []
    with np.errstate(all="ignore"):
        for bcode in bands:
            med = np.nanmedian(np.stack(per_band_stacks[bcode], axis=0), axis=0).astype(np.float32)
            composites.append(med)

    return np.stack(composites, axis=0), ref_grid


def _write_multiband_cog(
    stack_float: np.ndarray,
    bands: List[str],
    crs,
    transform,
    out_path: Path,
    scale_mode: str,
    aoi_geom_4326: Optional[dict],
) -> Tuple[int, float]:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    height, width = stack_float.shape[1], stack_float.shape[2]

    # Clip ke polygon AOI jika user upload GeoJSON
    if aoi_geom_4326 is not None:
        geom_crs = transform_geom("EPSG:4326", crs, aoi_geom_4326)
        outside = geometry_mask([geom_crs], out_shape=(height, width), transform=transform, invert=False)
        stack_float = stack_float.copy()
        stack_float[:, outside] = np.nan

    valid_ratio = round(float(np.count_nonzero(~np.isnan(stack_float[0])) / stack_float[0].size) * 100.0, 1)

    if scale_mode == "uint16":
        dtype = "uint16"
        nodata = 0
        out_arr = np.where(np.isnan(stack_float), 0, np.round(np.clip(stack_float, 0.0001, 1.0) * 10000.0)).astype(np.uint16)
    else:
        dtype = "float32"
        nodata = np.nan
        out_arr = stack_float.astype(np.float32)

    with tempfile.TemporaryDirectory() as tmpdir:
        raw_tif = Path(tmpdir) / "composite_raw.tif"
        profile = {
            "driver": "GTiff",
            "dtype": dtype,
            "count": len(bands),
            "width": width,
            "height": height,
            "crs": crs,
            "transform": transform,
            "nodata": nodata,
            "compress": "deflate",
        }
        with rasterio.open(raw_tif, "w", **profile) as dst:
            for idx, bcode in enumerate(bands, start=1):
                dst.write(out_arr[idx - 1], idx)
                dst.set_band_description(idx, BAND_TO_ASSET[bcode][1])

        cog_profile = cog_profiles.get("deflate")
        cog_profile.update({"blockxsize": 256, "blockysize": 256})
        cog_translate(
            str(raw_tif),
            str(out_path),
            cog_profile,
            in_memory=False,
            quiet=True,
            overview_level=4,
            overview_resampling="average",
        )

    return out_path.stat().st_size, valid_ratio


def _publish_composite_stac(
    item_id: str,
    dt_end: str,
    bbox_4326: Tuple[float, float, float, float],
    s3_uri: str,
    bands: List[str],
    valid_pct: float,
    size_bytes: int,
    scenes_used: List[str],
) -> None:
    stac_api_url = os.getenv("LOCAL_STAC_API_URL", "http://deforest-stac-api:8080")
    collection_id = os.getenv("LOCAL_STAC_COLLECTION", "sentinel-2-ndvi")
    ensure_stac_collection(stac_api_url, collection_id)

    minx, miny, maxx, maxy = bbox_4326
    stac_item = {
        "type": "Feature",
        "stac_version": "1.0.0",
        "id": item_id,
        "collection": collection_id,
        "bbox": [minx, miny, maxx, maxy],
        "geometry": {
            "type": "Polygon",
            "coordinates": [[
                [minx, miny], [maxx, miny], [maxx, maxy], [minx, maxy], [minx, miny],
            ]],
        },
        "properties": {
            "datetime": f"{dt_end}T00:00:00Z",
            "platform": "sentinel-2-composite",
            "eo:cloud_cover": 0.0,
            "bands": bands,
            "scenes_used": scenes_used,
            "ndvi:valid_ratio_pct": valid_pct,
            "cog:size_bytes": size_bytes,
        },
        "assets": {
            "multiband": {
                "href": s3_uri,
                "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                "title": f"Composite COG ({','.join(bands)})",
                "roles": ["data"],
            }
        },
        "links": [],
    }
    base = stac_api_url.rstrip("/")
    status, _ = _http_json("POST", f"{base}/collections/{collection_id}/items", stac_item)
    if status == 409:
        _http_json("PUT", f"{base}/collections/{collection_id}/items/{item_id}", stac_item)


def _run_composite_job(job_id: str, req: CompositeJobRequest) -> None:
    t_start = time.perf_counter()
    try:
        slug = _slugify(req.job_name)
        bbox, aoi_geom = _extract_aoi(req)

        # Validasi band
        bands = [b.strip().upper() for b in req.bands]
        unknown = [b for b in bands if b not in BAND_TO_ASSET]
        if unknown:
            raise ValueError(f"Band tidak dikenal: {unknown}. Didukung: {list(BAND_TO_ASSET.keys())}")

        _update_job(job_id, status="searching", progress_pct=5, step_message="Mencari scene Sentinel-2 di STAC API...")

        stac_url = os.getenv("STAC_API_URL", "https://earth-search.aws.element84.com/v1")
        catalog = Client.open(stac_url)

        def _search(start_dt: str, end_dt: str):
            res = catalog.search(
                collections=["sentinel-2-l2a"],
                bbox=bbox,
                datetime=f"{start_dt}/{end_dt}",
                query={"eo:cloud_cover": {"lt": req.max_cloud}},
                max_items=40,
            )
            items = list(res.items())
            items.sort(key=lambda i: i.properties.get("eo:cloud_cover", 100.0))
            return items[: req.scenes_per_period]

        t0_items = _search(req.t0_start, req.t0_end)
        t1_items = _search(req.t1_start, req.t1_end)

        if not t0_items or not t1_items:
            raise RuntimeError(
                f"Scene tidak cukup (T0={len(t0_items)}, T1={len(t1_items)}). Perluas tanggal atau naikkan max_cloud."
            )

        _update_job(
            job_id,
            status="building_t0",
            progress_pct=15,
            step_message=f"Streaming & composite T0 ({len(t0_items)} scene, {len(bands)} band)...",
            t0_scenes=[i.id for i in t0_items],
            t1_scenes=[i.id for i in t1_items],
        )

        def _cb_t0(idx, total, sid):
            pct = 15 + int((idx / total) * 30)
            _update_job(job_id, progress_pct=pct, step_message=f"T0 [{idx}/{total}] streaming {sid}...")

        t0_stack, ref_grid = _build_period_composite(
            t0_items, bands, bbox, req.cloud_buffer_px,
            cloud_mask_mode=req.cloud_mask_mode,
            cloud_prob_threshold=req.cloud_prob_threshold,
            ref_grid=None, on_scene_cb=_cb_t0,
        )

        _update_job(
            job_id,
            status="building_t1",
            progress_pct=50,
            step_message=f"Streaming & composite T1 ({len(t1_items)} scene, {len(bands)} band)...",
        )

        def _cb_t1(idx, total, sid):
            pct = 50 + int((idx / total) * 30)
            _update_job(job_id, progress_pct=pct, step_message=f"T1 [{idx}/{total}] streaming {sid}...")

        t1_stack, _ = _build_period_composite(
            t1_items, bands, bbox, req.cloud_buffer_px,
            cloud_mask_mode=req.cloud_mask_mode,
            cloud_prob_threshold=req.cloud_prob_threshold,
            ref_grid=ref_grid, on_scene_cb=_cb_t1,
        )

        _update_job(job_id, status="writing", progress_pct=85, step_message="Menulis COG T0 & T1...")
        crs, transform, _ = ref_grid
        job_dir = JOBS_ROOT / job_id
        t0_file = job_dir / f"{slug}_t0_composite.tif"
        t1_file = job_dir / f"{slug}_t1_composite.tif"

        t0_bytes, t0_valid = _write_multiband_cog(t0_stack, bands, crs, transform, t0_file, req.scale_mode, aoi_geom)
        t1_bytes, t1_valid = _write_multiband_cog(t1_stack, bands, crs, transform, t1_file, req.scale_mode, aoi_geom)

        stac_ids = []
        if req.publish_stac and req.scale_mode == "uint16":
            _update_job(job_id, status="uploading", progress_pct=93, step_message="Upload ke MinIO & publish ke pgSTAC...")
            t0_s3 = upload_to_minio(t0_file, f"composites/{job_id}/{t0_file.name}")
            t1_s3 = upload_to_minio(t1_file, f"composites/{job_id}/{t1_file.name}")
            t0_id = f"{slug}-t0-{req.t0_end}"
            t1_id = f"{slug}-t1-{req.t1_end}"
            _publish_composite_stac(t0_id, req.t0_end, bbox, t0_s3, bands, t0_valid, t0_bytes, [i.id for i in t0_items])
            _publish_composite_stac(t1_id, req.t1_end, bbox, t1_s3, bands, t1_valid, t1_bytes, [i.id for i in t1_items])
            stac_ids = [t0_id, t1_id]

        elapsed = round(time.perf_counter() - t_start, 2)
        _update_job(
            job_id,
            status="completed",
            progress_pct=100,
            step_message=f"Selesai dalam {elapsed}s!",
            elapsed_seconds=elapsed,
            outputs={
                "t0_url": f"/exports/jobs/{job_id}/{t0_file.name}",
                "t1_url": f"/exports/jobs/{job_id}/{t1_file.name}",
                "t0_size_mb": round(t0_bytes / (1024 * 1024), 2),
                "t1_size_mb": round(t1_bytes / (1024 * 1024), 2),
                "t0_valid_pct": t0_valid,
                "t1_valid_pct": t1_valid,
                "stac_ids": stac_ids,
            },
        )
    except Exception as exc:
        elapsed = round(time.perf_counter() - t_start, 2)
        _update_job(
            job_id,
            status="failed",
            step_message=f"Gagal: {exc}",
            error=str(exc),
            elapsed_seconds=elapsed,
        )


@app.get("/health")
def health():
    return {"status": "ok", "jobs_count": len(jobs_store)}


@app.get("/jobs")
def list_jobs():
    with jobs_lock:
        items = list(jobs_store.values())
    items.sort(key=lambda j: j.get("created_at", ""), reverse=True)
    return {"jobs": items[:30]}


@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    with jobs_lock:
        job = jobs_store.get(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job tidak ditemukan")
    return job


@app.post("/jobs/composite", status_code=202)
def create_composite_job(req: CompositeJobRequest):
    # Validasi cepat sebelum masuk queue background
    try:
        bbox, _ = _extract_aoi(req)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))

    job_id = uuid.uuid4().hex[:10]
    now = datetime.now(timezone.utc).isoformat()
    job_record = {
        "job_id": job_id,
        "job_name": req.job_name,
        "status": "queued",
        "progress_pct": 0,
        "step_message": "Antri di background worker...",
        "bbox": list(bbox),
        "bands": [b.strip().upper() for b in req.bands],
        "scale_mode": req.scale_mode,
        "t0_range": f"{req.t0_start} s/d {req.t0_end}",
        "t1_range": f"{req.t1_start} s/d {req.t1_end}",
        "created_at": now,
        "updated_at": now,
        "outputs": None,
        "error": None,
    }
    with jobs_lock:
        jobs_store[job_id] = job_record
        _save_jobs()

    executor.submit(_run_composite_job, job_id, req)
    return job_record
