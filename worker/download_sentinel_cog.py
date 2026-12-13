"""
Core bersama + CLI: Sentinel-2 L2A (STAC + COG) -> COG bebas awan -> MinIO + pgSTAC.
TANPA GEE, TANPA GCS, TANPA GeoServer.

Sumber   : STAC API (default AWS Earth Search, koleksi `sentinel-2-c1-l2a` = L2A reprocessed
           ESA Collection-1: semua asset COG publik + cloud probability per scene).
Core     : windowed HTTP range read -> WarpedVRT (semua band rapat ke satu grid) ->
           mask SCL (+ cloud probability) -> composite nanmedian per strip -> COG.
Paralel  : baca remote memakai `IO_WORKERS` thread; memori dibatasi per strip
           (`STRIP_MEM_MB`) sehingga tidak bergantung pada luas AOI.

CLI      : scene -> Multi-Band COG (uint16, skala 0.0001, nodata=0):
             1: B02 (blue)  2: B03 (green)  3: B04 (red)  4: B08 (nir)  5: B11 (swir16)  6: B12 (swir22)
           Ekspresi TiTiler pada asset `multiband`:
             RGB  b3;b2;b1 | SWIR b5;b4;b3 | NDVI (b4-b3)/(b4+b3) | NDMI (b4-b5)/(b4+b5) | NBR (b4-b6)/(b4+b6)
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import re
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import warnings
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timezone
from functools import partial
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, NamedTuple, Optional, Sequence, Tuple

import boto3
import numpy as np
import psycopg
import rasterio
from botocore.client import Config
from dotenv import load_dotenv
from pystac_client import Client
from rasterio.enums import Resampling
from rasterio.errors import RasterioError
from rasterio.features import geometry_mask
from rasterio.transform import Affine
from rasterio.vrt import WarpedVRT
from rasterio.warp import transform_bounds, transform_geom
from rasterio.windows import Window, bounds as window_bounds, from_bounds, transform as window_transform
from rio_cogeo.cogeo import cog_translate, cog_validate
from rio_cogeo.profiles import cog_profiles

try:
    import resource
except ImportError:
    resource = None

load_dotenv()

BBox = Tuple[float, float, float, float]
Grid = Tuple[Any, Affine, int, int]

DEFAULT_STAC_URL = "https://earth-search.aws.element84.com/v1"
DEFAULT_STAC_COLLECTION = "sentinel-2-c1-l2a"
DEFAULT_BANDS = ("B02", "B03", "B04", "B08", "B11", "B12")

SCL_CLOUD_SHADOW = (3, 8, 9, 10)
SCL_INVALID = (0, 1, 2, 11)
CLOUD_MASK_MODES = ("scl_cloud_prob", "scl_only", "s2cloudless")

COG_TYPE = "image/tiff; application=geotiff; profile=cloud-optimized"
GEOJSON_TYPE = "application/geo+json"
STAC_EXTENSIONS = [
    "https://stac-extensions.github.io/eo/v1.1.0/schema.json",
    "https://stac-extensions.github.io/projection/v1.1.0/schema.json",
    "https://stac-extensions.github.io/raster/v1.1.0/schema.json",
    "https://stac-extensions.github.io/processing/v1.2.0/schema.json",
]
ITEM_ASSETS_EXTENSION = "https://stac-extensions.github.io/item-assets/v1.0.0/schema.json"

KEY_SCL = "__scl"
KEY_CLOUD = "__cloud"
FLOAT_NODATA = -9999.0

OUT_DIR = Path(os.getenv("OUT_DIR", "/data/output"))


class Band(NamedTuple):
    asset: str
    description: str
    resolution: int
    center_wavelength: float
    full_width_half_max: float


BAND_TO_ASSET: Dict[str, Band] = {
    "B01": Band("coastal", "B01_Coastal", 60, 0.443, 0.027),
    "B02": Band("blue", "B02_Blue", 10, 0.490, 0.098),
    "B03": Band("green", "B03_Green", 10, 0.560, 0.045),
    "B04": Band("red", "B04_Red", 10, 0.665, 0.038),
    "B05": Band("rededge1", "B05_RedEdge1", 20, 0.704, 0.019),
    "B06": Band("rededge2", "B06_RedEdge2", 20, 0.740, 0.018),
    "B07": Band("rededge3", "B07_RedEdge3", 20, 0.783, 0.028),
    "B08": Band("nir", "B08_NIR", 10, 0.842, 0.145),
    "B8A": Band("nir08", "B8A_NIR08", 20, 0.865, 0.033),
    "B09": Band("nir09", "B09_NIR09", 60, 0.945, 0.026),
    "B11": Band("swir16", "B11_SWIR16", 20, 1.610, 0.143),
    "B12": Band("swir22", "B12_SWIR22", 20, 2.190, 0.242),
}


# ----------------------------------------------------------------- konfigurasi & util
def _env_int(name: str, default: int, lo: Optional[int] = None, hi: Optional[int] = None) -> int:
    try:
        value = int(str(os.getenv(name, "")).strip() or default)
    except ValueError:
        value = default
    if lo is not None:
        value = max(lo, value)
    if hi is not None:
        value = min(hi, value)
    return value


def io_workers() -> int:
    return _env_int("IO_WORKERS", 4, 1, 16)


def max_aoi_pixels() -> int:
    return _env_int("MAX_AOI_PIXELS", 30_000_000, 100_000, 500_000_000)


def strip_mem_mb() -> int:
    return _env_int("STRIP_MEM_MB", 512, 64, 8192)


def local_stac_url() -> str:
    return os.getenv("LOCAL_STAC_API_URL", f"http://localhost:{os.getenv('STAC_API_PORT', '8080')}").rstrip("/")


def upstream_stac_url() -> str:
    return os.getenv("STAC_API_URL", DEFAULT_STAC_URL).rstrip("/")


def upstream_collection() -> str:
    return os.getenv("STAC_COLLECTION", DEFAULT_STAC_COLLECTION)


def collection_ids() -> Dict[str, str]:
    return {
        "scenes": os.getenv("LOCAL_STAC_COLLECTION") or "sentinel-2-ndvi",
        "composites": os.getenv("LOCAL_STAC_COLLECTION_COMPOSITES") or "sentinel-2-composites",
        "alerts": os.getenv("LOCAL_STAC_COLLECTION_ALERTS") or "deforestation-delta",
    }


def parse_date(value: Any, label: str) -> date:
    try:
        return date.fromisoformat(str(value).strip())
    except ValueError as exc:
        raise ValueError(f"Format tanggal {label} tidak valid: {value!r}. Gunakan YYYY-MM-DD.") from exc


def validate_bbox(parts: Sequence[float]) -> BBox:
    if len(parts) != 4:
        raise ValueError(f"Format bbox tidak valid: {list(parts)}. Gunakan: min_lon,min_lat,max_lon,max_lat")
    try:
        minx, miny, maxx, maxy = (float(v) for v in parts)
    except (TypeError, ValueError) as exc:
        raise ValueError("BBOX berisi nilai non-numerik.") from exc
    if not all(math.isfinite(v) for v in (minx, miny, maxx, maxy)):
        raise ValueError("BBOX berisi nilai non-numerik.")
    if not (-180.0 <= minx < maxx <= 180.0 and -90.0 <= miny < maxy <= 90.0):
        raise ValueError(
            f"BBOX tidak valid: {minx},{miny},{maxx},{maxy}. min harus lebih kecil dari max dan berada di rentang lon/lat."
        )
    return minx, miny, maxx, maxy


def parse_bbox(raw: Any) -> BBox:
    parts = [float(p) for p in str(raw).replace(",", " ").split() if p.strip()]
    return validate_bbox(parts)


def estimate_pixels(bbox: BBox) -> Tuple[int, int]:
    minx, miny, maxx, maxy = bbox
    lat = math.radians(0.5 * (miny + maxy))
    width = max(1, round((maxx - minx) * 111_320.0 * math.cos(lat) / 10.0))
    height = max(1, round((maxy - miny) * 110_574.0 / 10.0))
    return height, width


def assert_aoi_size(bbox: BBox, limit: Optional[int] = None) -> int:
    limit = limit or max_aoi_pixels()
    height, width = estimate_pixels(bbox)
    pixels = height * width
    if pixels > limit:
        raise ValueError(
            f"AOI terlalu besar (±{height}x{width} piksel 10 m ≈ {pixels / 1e6:.1f} MP, batas {limit / 1e6:.1f} MP). "
            "Perkecil bbox/AOI atau naikkan batasnya."
        )
    return pixels


def normalize_bands(values: Sequence[str]) -> List[str]:
    bands: List[str] = []
    for value in values or []:
        code = str(value).strip().upper()
        if code and code not in bands:
            bands.append(code)
    unknown = [b for b in bands if b not in BAND_TO_ASSET]
    if unknown:
        raise ValueError(f"Band tidak dikenal: {unknown}. Didukung: {list(BAND_TO_ASSET)}")
    if not bands:
        raise ValueError("Minimal satu band harus dipilih.")
    return bands


def slugify(name: str, fallback: str = "aoi-sample") -> str:
    clean = re.sub(r"[^a-zA-Z0-9_-]+", "-", str(name or "")).strip("-").lower()
    return clean[:48] or fallback


def iso_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def peak_rss_mb() -> Optional[float]:
    if resource is None:
        return None
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)


def get_scale_offset(asset) -> Tuple[float, float]:
    extra = getattr(asset, "extra_fields", None) or {}
    for band in extra.get("raster:bands") or []:
        if not isinstance(band, dict):
            continue
        try:
            return float(band.get("scale", 1.0)), float(band.get("offset", 0.0))
        except (TypeError, ValueError):
            continue
    return 1.0, 0.0


# ----------------------------------------------------------------- morfologi biner
def _window_reduce(mask: np.ndarray, radius: int, axis: int, op) -> np.ndarray:
    if radius <= 0:
        return mask
    pad = [(0, 0)] * mask.ndim
    pad[axis] = (radius, radius)
    padded = np.pad(mask.astype(bool), pad, mode="constant", constant_values=False)
    length = mask.shape[axis]
    index = [slice(None)] * mask.ndim
    out: Optional[np.ndarray] = None
    for shift in range(2 * radius + 1):
        index[axis] = slice(shift, shift + length)
        view = padded[tuple(index)]
        if out is None:
            out = view.copy()
        else:
            op(out, view, out=out)
    return out


def binary_dilate(mask: np.ndarray, radius: int) -> np.ndarray:
    return _window_reduce(_window_reduce(mask, radius, 0, np.logical_or), radius, 1, np.logical_or)


def binary_erode(mask: np.ndarray, radius: int) -> np.ndarray:
    return _window_reduce(_window_reduce(mask, radius, 0, np.logical_and), radius, 1, np.logical_and)


# ----------------------------------------------------------------- baca COG remote
def gdal_env() -> rasterio.Env:
    return rasterio.Env(
        GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",
        GDAL_HTTP_MERGE_CONSECUTIVE_RANGES="YES",
        CPL_VSIL_CURL_ALLOWED_EXTENSIONS=".tif,.tiff",
        GDAL_HTTP_MAX_RETRY=_env_int("GDAL_HTTP_MAX_RETRY", 0, 0, 20),
        GDAL_HTTP_RETRY_CODES=os.getenv("GDAL_HTTP_RETRY_CODES", "429,500,502,503,504"),
        GDAL_HTTP_TIMEOUT=_env_int("GDAL_HTTP_TIMEOUT", 30, 5, 600),
        GDAL_CACHEMAX=_env_int("GDAL_CACHEMAX_MB", 256, 16, 4096),
    )


TRANSIENT_ERRORS = (RasterioError, ConnectionError, TimeoutError)


def with_retries(fn: Callable[[], Any], what: str = "", attempts: Optional[int] = None, base_delay: float = 1.0):
    """Ulangi saat error jaringan/GDAL yang sementara, dengan batas waktu total agar tidak menggantung lama."""
    attempts = attempts or _env_int("IO_ATTEMPTS", 4, 1, 10)
    deadline = _env_int("IO_RETRY_DEADLINE", 150, 10, 3600)
    started = time.monotonic()
    last: Optional[BaseException] = None
    for attempt in range(attempts):
        try:
            return fn()
        except TRANSIENT_ERRORS as exc:
            last = exc
            elapsed = time.monotonic() - started
            if attempt == attempts - 1 or elapsed >= deadline:
                break
            time.sleep(base_delay * (2 ** attempt) + random.uniform(0.0, 0.5))
    raise RuntimeError(
        f"{what or 'Operasi'} gagal setelah {time.monotonic() - started:.0f} detik "
        f"(jaringan/STAC/S3 tidak merespons): {last}"
    ) from last


def _direct_window(src, grid: Grid, window: Window) -> Optional[Window]:
    crs, transform, _, _ = grid
    if src.crs != crs:
        return None
    st = src.transform
    if abs(st.a - transform.a) > 1e-6 * abs(transform.a) or abs(st.e - transform.e) > 1e-6 * abs(transform.e):
        return None
    dx = (transform.c - st.c) / transform.a
    dy = (transform.f - st.f) / transform.e
    if abs(dx - round(dx)) > 1e-3 or abs(dy - round(dy)) > 1e-3:
        return None
    return Window(int(round(dx)) + window.col_off, int(round(dy)) + window.row_off, window.width, window.height)


def read_window_aligned(
    href: str,
    grid: Grid,
    window: Window,
    resampling: Resampling = Resampling.bilinear,
    nodata: int = 0,
    out_shape: Optional[Tuple[int, int]] = None,
) -> np.ndarray:
    """Baca `window` (indeks pada grid target) dari `href`; keluaran selalu tepat di grid target."""

    def _read() -> np.ndarray:
        with gdal_env():
            with rasterio.open(href) as src:
                direct = _direct_window(src, grid, window)
                if direct is not None:
                    return src.read(
                        1, window=direct, out_shape=out_shape, resampling=resampling,
                        boundless=True, fill_value=nodata,
                    )
                crs, transform, height, width = grid
                with WarpedVRT(
                    src, crs=crs, transform=transform, width=width, height=height,
                    resampling=resampling, src_nodata=nodata, dst_nodata=nodata, num_threads=1,
                ) as vrt:
                    return vrt.read(1, window=window, out_shape=out_shape, resampling=resampling)

    name = urllib.parse.urlparse(href).path.rsplit("/", 1)[-1] or href
    return with_retries(_read, what=f"baca {name}")


def grid_for_bbox(anchor_href: str, bbox_4326: BBox) -> Grid:
    """Grid target = grid native band anchor (10 m); extent menutup seluruh bbox."""

    def _build() -> Grid:
        with gdal_env():
            with rasterio.open(anchor_href) as src:
                bounds = transform_bounds("EPSG:4326", src.crs, *bbox_4326, densify_pts=21)
                win = from_bounds(*bounds, transform=src.transform)
                col0, row0 = math.floor(win.col_off + 1e-6), math.floor(win.row_off + 1e-6)
                col1 = math.ceil(win.col_off + win.width - 1e-6)
                row1 = math.ceil(win.row_off + win.height - 1e-6)
                win = Window(col0, row0, col1 - col0, row1 - row0)
                return src.crs, src.window_transform(win), int(win.height), int(win.width)

    return with_retries(_build, what="menentukan grid target")


def grid_bbox_4326(grid: Grid) -> BBox:
    crs, transform, height, width = grid
    left, bottom, right, top = window_bounds(Window(0, 0, width, height), transform)
    out = transform_bounds(crs, "EPSG:4326", left, bottom, right, top, densify_pts=21)
    return float(out[0]), float(out[1]), float(out[2]), float(out[3])


def parallel_map(fn: Callable[[Any], Any], items: Sequence[Any], pool: Optional[ThreadPoolExecutor]) -> List[Any]:
    """Jalankan `fn` paralel; urutan hasil selalu sama dengan urutan input."""
    if pool is None or len(items) <= 1:
        return [fn(item) for item in items]
    futures = [pool.submit(fn, item) for item in items]
    return [future.result() for future in futures]


# ----------------------------------------------------------------- pencarian & pemilihan scene
@dataclass
class Scene:
    item: Any
    id: str
    datetime: Optional[datetime]
    cloud_cover: Optional[float]
    band_hrefs: Dict[str, str]
    scale_offset: Dict[str, Tuple[float, float]]
    scl_href: Optional[str]
    cloud_href: Optional[str]
    grid_code: Optional[str]
    aoi_valid_pct: Optional[float] = None
    cloud_mask: str = "scl"
    extra_mask_small: Optional[np.ndarray] = None
    _small_index: Optional[Tuple[np.ndarray, np.ndarray]] = None

    @property
    def has_cloud_prob(self) -> bool:
        return self.cloud_href is not None

    def small_index(self, grid: Grid) -> Tuple[np.ndarray, np.ndarray]:
        small_h, small_w = self.extra_mask_small.shape
        _, _, height, width = grid
        if self._small_index is None or self._small_index[0].size != height:
            rows = (np.arange(height) * small_h // max(1, height)).clip(0, small_h - 1)
            cols = (np.arange(width) * small_w // max(1, width)).clip(0, small_w - 1)
            self._small_index = (rows, cols)
        return self._small_index


class SearchResult(NamedTuple):
    items: List[Any]
    method: str
    duplicates: int


def make_scene(item, bands: Sequence[str]) -> Scene:
    assets = getattr(item, "assets", {}) or {}
    missing = [b for b in bands if BAND_TO_ASSET[b].asset not in assets]
    if missing:
        raise ValueError(f"asset tidak tersedia: {', '.join(missing)}")
    props = item.properties or {}
    cloud_asset = assets.get("cloud")
    return Scene(
        item=item,
        id=item.id,
        datetime=item.datetime,
        cloud_cover=props.get("eo:cloud_cover"),
        band_hrefs={b: assets[BAND_TO_ASSET[b].asset].href for b in bands},
        scale_offset={b: get_scale_offset(assets[BAND_TO_ASSET[b].asset]) for b in bands},
        scl_href=assets["scl"].href if "scl" in assets else None,
        cloud_href=cloud_asset.href if cloud_asset is not None and cloud_asset.href else None,
        grid_code=props.get("grid:code") or props.get("s2:mgrs_tile"),
    )


def scene_record(scene: Scene) -> Dict[str, Any]:
    cloud = scene.cloud_cover
    return {
        "id": scene.id,
        "datetime": iso_utc(scene.datetime) if scene.datetime is not None else None,
        "eo:cloud_cover": round(float(cloud), 2) if cloud is not None else None,
        "aoi_valid_pct": scene.aoi_valid_pct,
        "cloud_mask": scene.cloud_mask,
    }


def open_catalog(url: Optional[str] = None) -> Client:
    return with_retries(lambda: Client.open(url or upstream_stac_url()), what="membuka STAC API")


def find_candidates(
    catalog: Client,
    bbox: BBox,
    start: Any,
    end: Any,
    max_cloud: float,
    count: int,
    collection: Optional[str] = None,
) -> SearchResult:
    """Scene dengan cloud cover terkecil (urut di server bila didukung); duplikat satu akuisisi dibuang."""
    start_date = parse_date(start, "mulai")
    end_date = parse_date(end, "selesai")
    if end_date < start_date:
        raise ValueError("Tanggal selesai lebih awal dari tanggal mulai.")
    base = dict(
        collections=[collection or upstream_collection()],
        bbox=list(bbox),
        datetime=f"{start_date.isoformat()}T00:00:00Z/{end_date.isoformat()}T23:59:59Z",
        query={"eo:cloud_cover": {"lt": float(max_cloud)}},
    )
    wanted = max(1, min(int(count), 100))
    attempts = [
        ("POST+sortby", dict(method="POST", sortby=[{"field": "properties.eo:cloud_cover", "direction": "asc"}],
                             limit=wanted, max_items=wanted)),
        ("GET+sortby", dict(method="GET", sortby="+properties.eo:cloud_cover", limit=wanted, max_items=wanted)),
        ("POST", dict(method="POST", limit=wanted, max_items=wanted)),
        ("GET", dict(method="GET", limit=wanted, max_items=wanted)),
    ]
    errors: List[str] = []
    items: List[Any] = []
    method = ""
    for name, kwargs in attempts:
        try:
            items = list(catalog.search(**base, **kwargs).items())
            method = name
            errors = []
            break
        except Exception as exc:
            errors.append(f"{name}: {str(exc)[:160]}")
    if errors:
        raise RuntimeError("Pencarian STAC gagal: " + " | ".join(errors))

    items.sort(key=lambda i: (i.properties or {}).get("eo:cloud_cover", float("inf")))
    unique: Dict[Tuple[Any, str], Any] = {}
    for item in items:
        props = item.properties or {}
        key = (props.get("grid:code") or props.get("s2:mgrs_tile"), str(props.get("datetime") or "")[:10])
        unique.setdefault(key, item)
    return SearchResult(list(unique.values()), method, len(items) - len(unique))


def scene_aoi_valid_pct(scene: Scene, grid: Grid) -> Optional[float]:
    if not scene.scl_href:
        return None
    _, _, height, width = grid
    factor = max(1, max(height, width) // 512)
    out_shape = (max(1, math.ceil(height / factor)), max(1, math.ceil(width / factor)))
    scl = read_window_aligned(scene.scl_href, grid, Window(0, 0, width, height), Resampling.nearest, out_shape=out_shape)
    invalid = np.isin(scl, SCL_INVALID) | np.isin(scl, SCL_CLOUD_SHADOW)
    return round(float(np.count_nonzero(~invalid)) / max(1, invalid.size) * 100.0, 1)


def rank_candidates(
    items: List[Any],
    bands: Sequence[str],
    grid: Grid,
    count: int,
    pool: Optional[ThreadPoolExecutor] = None,
    min_valid_pct: float = 1.0,
    notes: Optional[List[str]] = None,
) -> List[Scene]:
    """Pilih `count` scene dengan piksel valid terbanyak di atas AOI (bukan cloud cover satu tile)."""
    scenes: List[Scene] = []
    for item in items:
        try:
            scenes.append(make_scene(item, bands))
        except ValueError as exc:
            if notes is not None:
                notes.append(f"{item.id} dilewati ({exc}).")
    if not scenes:
        return []
    for scene, pct in zip(scenes, parallel_map(lambda s: scene_aoi_valid_pct(s, grid), scenes, pool)):
        scene.aoi_valid_pct = pct
    usable = [s for s in scenes if s.aoi_valid_pct is None or s.aoi_valid_pct >= min_valid_pct] or scenes
    usable.sort(key=lambda s: -(s.aoi_valid_pct if s.aoi_valid_pct is not None else -1.0))
    return usable[:count]


def compute_s2cloudless_small(
    scene: Scene, grid: Grid, threshold_pct: int, pool: Optional[ThreadPoolExecutor] = None
) -> Tuple[Optional[np.ndarray], Optional[str]]:
    """s2cloudless pada L2A (eksperimental: model dilatih pada L1C, B10 diisi 0), resolusi <= 512 px."""
    keys = ["coastal", "blue", "red", "rededge1", "nir", "nir08", "nir09", None, "swir16", "swir22"]
    _, _, height, width = grid
    try:
        from s2cloudless import S2PixelCloudDetector

        assets = scene.item.assets or {}
        factor = max(1, max(height, width) // 512)
        small = (max(1, math.ceil(height / factor)), max(1, math.ceil(width / factor)))
        requests = []
        for index, key in enumerate(keys):
            if key is None:
                continue
            if key not in assets:
                return None, f"band {key} tidak tersedia"
            requests.append((index, assets[key]))

        def _grab(req):
            index, asset = req
            raw = read_window_aligned(asset.href, grid, Window(0, 0, width, height), Resampling.bilinear, out_shape=small)
            scale, offset = get_scale_offset(asset)
            return index, np.clip(raw.astype(np.float32) * scale + offset, 0.0, 1.0)

        stack = np.zeros(small + (len(keys),), dtype=np.float32)
        for index, refl in parallel_map(_grab, requests, pool):
            stack[:, :, index] = refl
        detector = S2PixelCloudDetector(threshold=threshold_pct / 100.0, average_over=2, dilation_size=1, all_bands=False)
        return detector.get_cloud_masks(stack[np.newaxis, ...])[0].astype(bool), None
    except Exception as exc:
        return None, f"{type(exc).__name__}: {str(exc)[:160]}"


def resolve_cloud_mask(
    periods: Dict[str, List[Scene]],
    requested: str,
    grid: Grid,
    cloud_prob_threshold: int,
    pool: Optional[ThreadPoolExecutor] = None,
    notes: Optional[List[str]] = None,
    on_scene: Optional[Callable[[Scene], None]] = None,
) -> str:
    """Satu aturan mask untuk semua scene T0 & T1; penurunan mode dicatat, tidak diam-diam."""
    append = notes.append if notes is not None else (lambda _msg: None)
    every = [scene for scenes in periods.values() for scene in scenes]
    if requested not in CLOUD_MASK_MODES:
        raise ValueError(f"cloud_mask_mode tidak dikenal: {requested}. Didukung: {list(CLOUD_MASK_MODES)}")
    labels = {"scl_cloud_prob": "scl+prob", "scl_only": "scl", "s2cloudless": "scl+s2cloudless"}

    if requested == "s2cloudless":
        failed: List[str] = []
        for scene in every:
            if on_scene is not None:
                on_scene(scene)
            mask, error = compute_s2cloudless_small(scene, grid, cloud_prob_threshold, pool)
            if mask is None:
                failed.append(f"{scene.id} ({error})")
            else:
                scene.extra_mask_small = mask
                scene.small_index(grid)
        if not failed:
            for scene in every:
                scene.cloud_mask = labels[requested]
            return requested
        append(f"s2cloudless gagal untuk {len(failed)} scene (contoh: {failed[0]}); job memakai mode lain.")
        requested = "scl_cloud_prob"

    if requested == "scl_cloud_prob":
        missing = [s.id for s in every if not s.has_cloud_prob]
        if missing:
            append(
                f"Cloud probability tidak tersedia untuk {len(missing)} scene; "
                "agar T0 dan T1 konsisten seluruh job memakai SCL saja."
            )
            requested = "scl_only"

    for scene in every:
        scene.cloud_mask = labels[requested]
        scene.extra_mask_small = None
        scene._small_index = None
    return requested


# ----------------------------------------------------------------- composite streaming
ReadRequest = Tuple[str, str, Resampling, int]


@dataclass(frozen=True)
class Strip:
    row_off: int
    n_rows: int
    halo_top: int
    halo_bottom: int
    height: int
    width: int

    @property
    def window(self) -> Window:
        return Window(0, self.row_off, self.width, self.n_rows)

    def crop(self, arr: np.ndarray) -> np.ndarray:
        return arr[self.halo_top:self.halo_top + self.n_rows]


def split_rows(height: int, max_rows: int) -> List[Tuple[int, int]]:
    """Bagi tinggi grid menjadi strip berimbang (selisih <= 1 baris), masing-masing <= max_rows."""
    count = max(1, math.ceil(height / max_rows))
    base, extra = divmod(height, count)
    parts: List[Tuple[int, int]] = []
    row = 0
    for index in range(count):
        size = base + (1 if index < extra else 0)
        parts.append((row, size))
        row += size
    return parts


def choose_strip_rows(height: int, width: int, arrays_per_strip: int, budget_mb: Optional[int] = None) -> int:
    """Tinggi strip (kelipatan 256) agar kerja satu strip tetap di bawah anggaran memori."""
    budget = (budget_mb or strip_mem_mb()) * 1024 * 1024
    per_row = max(1, arrays_per_strip) * max(1, width) * 4 * 3
    rows = max(256, min(1024, int(budget // per_row) // 256 * 256))
    return min(rows, height)


def nanmedian_combine(preps: List[Dict[str, np.ndarray]]) -> Dict[str, np.ndarray]:
    if len(preps) == 1:
        return preps[0]
    out: Dict[str, np.ndarray] = {}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        for key in preps[0]:
            out[key] = np.nanmedian(np.stack([prep[key] for prep in preps], axis=0), axis=0).astype(np.float32, copy=False)
    return out


def composite_strips(
    scenes: Sequence[Scene],
    grid: Grid,
    plan: Callable[[Scene], Sequence[ReadRequest]],
    prepare: Callable[[Scene, Strip, Dict[str, np.ndarray]], Dict[str, np.ndarray]],
    pool: Optional[ThreadPoolExecutor] = None,
    strip_rows: Optional[int] = None,
    on_strip: Optional[Callable[[int, int], None]] = None,
) -> Iterator[Tuple[Strip, Dict[str, np.ndarray]]]:
    """Stream composite: satu strip baris dibaca paralel, dimasker, lalu digabung dengan nanmedian.

    `plan(scene)` -> daftar (key, href, resampling, halo_baris). Request dengan halo > 0 dibaca
    bersama baris tetangganya agar dilasi buffer awan tidak terpotong di batas strip.
    """
    _, _, height, width = grid
    plans = [list(plan(scene)) for scene in scenes]
    halo = max((req[3] for reqs in plans for req in reqs), default=0)
    parts = split_rows(height, strip_rows or height)
    for index, (row_off, n_rows) in enumerate(parts):
        top, bottom = min(halo, row_off), min(halo, height - (row_off + n_rows))
        strip = Strip(row_off, n_rows, top, bottom, height, width)
        plain, wide = strip.window, Window(0, row_off - top, width, n_rows + top + bottom)
        requests = [
            (si, key, wide if req_halo > 0 else plain, href, resampling)
            for si, reqs in enumerate(plans)
            for key, href, resampling, req_halo in reqs
        ]
        arrays = parallel_map(lambda r: read_window_aligned(r[3], grid, r[2], r[4]), requests, pool)
        per_scene: List[Dict[str, np.ndarray]] = [{} for _ in scenes]
        for (si, key, _, _, _), arr in zip(requests, arrays):
            per_scene[si][key] = arr
        combined = nanmedian_combine([prepare(scene, strip, per_scene[si]) for si, scene in enumerate(scenes)])
        if on_strip is not None:
            on_strip(index + 1, len(parts))
        yield strip, combined


def reflectance_plan(scene: Scene, bands: Sequence[str], cloud_buffer_px: int = 0) -> List[ReadRequest]:
    reqs: List[ReadRequest] = [(b, scene.band_hrefs[b], Resampling.bilinear, 0) for b in bands]
    if scene.scl_href:
        reqs.append((KEY_SCL, scene.scl_href, Resampling.nearest, cloud_buffer_px))
    if scene.cloud_mask == "scl+prob" and scene.cloud_href:
        reqs.append((KEY_CLOUD, scene.cloud_href, Resampling.bilinear, cloud_buffer_px))
    return reqs


def scene_invalid_mask(
    scene: Scene, strip: Strip, arrays: Dict[str, np.ndarray], prob_threshold: int, buffer_px: int
) -> Optional[np.ndarray]:
    scl, cloud = arrays.get(KEY_SCL), arrays.get(KEY_CLOUD)
    invalid: Optional[np.ndarray] = None
    if scl is not None or cloud is not None:
        shape = (scl if scl is not None else cloud).shape
        bad = np.isin(scl, SCL_INVALID) if scl is not None else np.zeros(shape, dtype=bool)
        cloudy = np.isin(scl, SCL_CLOUD_SHADOW) if scl is not None else np.zeros(shape, dtype=bool)
        if cloud is not None:
            cloudy |= cloud > prob_threshold
        invalid = strip.crop(bad | binary_dilate(cloudy, buffer_px))
    if scene.extra_mask_small is not None:
        rows, cols = scene.small_index((None, None, strip.height, strip.width))
        extra = scene.extra_mask_small[np.ix_(rows[strip.row_off:strip.row_off + strip.n_rows], cols)]
        invalid = extra if invalid is None else (invalid | extra)
    return invalid


def reflectance_prepare(
    scene: Scene, strip: Strip, arrays: Dict[str, np.ndarray],
    bands: Sequence[str], prob_threshold: int, buffer_px: int,
) -> Dict[str, np.ndarray]:
    """Reflektansi BOA [0.0001, 1.0] (scale/offset per asset) dengan NaN pada awan/nodata."""
    invalid = scene_invalid_mask(scene, strip, arrays, prob_threshold, buffer_px)
    out: Dict[str, np.ndarray] = {}
    for b in bands:
        raw = arrays[b]
        scale, offset = scene.scale_offset[b]
        refl = raw.astype(np.float32)
        if scale != 1.0:
            refl *= scale
        if offset:
            refl += offset
        np.clip(refl, 0.0001, 1.0, out=refl)
        refl[(raw == 0) if invalid is None else (invalid | (raw == 0))] = np.nan
        out[b] = refl
    return out


def reflectance_composite(
    scenes: Sequence[Scene],
    grid: Grid,
    bands: Sequence[str],
    prob_threshold: int = 20,
    buffer_px: int = 0,
    pool: Optional[ThreadPoolExecutor] = None,
    strip_rows: Optional[int] = None,
    on_strip: Optional[Callable[[int, int], None]] = None,
) -> Iterator[Tuple[Strip, Dict[str, np.ndarray]]]:
    return composite_strips(
        scenes, grid,
        partial(reflectance_plan, bands=bands, cloud_buffer_px=buffer_px),
        partial(reflectance_prepare, bands=bands, prob_threshold=prob_threshold, buffer_px=buffer_px),
        pool=pool, strip_rows=strip_rows, on_strip=on_strip,
    )


# ----------------------------------------------------------------- statistik & penulis COG
class BandStats:
    __slots__ = ("total", "count", "sum", "sum_sq", "minimum", "maximum")

    def __init__(self, total: int = 0):
        self.total = max(1, int(total))
        self.count = 0
        self.sum = 0.0
        self.sum_sq = 0.0
        self.minimum: Optional[float] = None
        self.maximum: Optional[float] = None

    def update(self, values: np.ndarray) -> None:
        if values.size == 0:
            return
        flat = values.reshape(-1).astype(np.float64, copy=False)
        low, high = float(flat.min()), float(flat.max())
        self.count += int(flat.size)
        self.sum += float(flat.sum())
        self.sum_sq += float(np.dot(flat, flat))
        self.minimum = low if self.minimum is None else min(self.minimum, low)
        self.maximum = high if self.maximum is None else max(self.maximum, high)

    @property
    def valid_percent(self) -> float:
        return round(self.count / self.total * 100.0, 1)

    def as_dict(self) -> Dict[str, Any]:
        if self.count == 0:
            return {"valid_percent": 0.0}
        mean = self.sum / self.count
        stddev = math.sqrt(max(self.sum_sq / self.count - mean * mean, 0.0))
        return {
            "minimum": round(self.minimum, 4),
            "maximum": round(self.maximum, 4),
            "mean": round(mean, 4),
            "stddev": round(stddev, 4),
            "valid_percent": self.valid_percent,
        }


def cog_options(dtype: str, num_threads: int) -> dict:
    profile = cog_profiles.get("deflate")
    profile.update({
        "blockxsize": 256,
        "blockysize": 256,
        "predictor": 2 if dtype == "uint16" else 3,
        "num_threads": str(num_threads),
    })
    return profile


def finalize_cog(
    raw_path: Path,
    out_path: Path,
    dtype: str,
    num_threads: Optional[int] = None,
    overview_resampling: Optional[str] = None,
) -> int:
    """Ubah TIFF mentah menjadi COG valid (tile 256, 4 level overview); gagal jika hasil bukan COG."""
    num_threads = num_threads or io_workers()
    if overview_resampling is None:
        overview_resampling = "average"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    cog_translate(
        str(raw_path), str(out_path), cog_options(dtype, num_threads),
        in_memory=False, quiet=True, overview_level=4, overview_resampling=overview_resampling,
        config={"GDAL_NUM_THREADS": str(num_threads)},
    )
    is_valid, errors, _ = cog_validate(str(out_path), quiet=True)
    if not is_valid:
        raise RuntimeError(f"Hasil bukan COG yang valid: {errors}")
    return out_path.stat().st_size


def write_composite_cog(
    out_path: Path,
    bands: Sequence[str],
    grid: Grid,
    strips: Iterator[Tuple[Strip, Dict[str, np.ndarray]]],
    scale_mode: str = "uint16",
    clip_geom: Optional[dict] = None,
    num_threads: Optional[int] = None,
) -> Dict[str, Any]:
    """Tulis composite (keluaran `reflectance_composite`) strip demi strip menjadi Multi-Band COG."""
    crs, transform, height, width = grid
    if scale_mode not in ("uint16", "float32"):
        raise ValueError(f"scale_mode tidak dikenal: {scale_mode}")
    is_uint16 = scale_mode == "uint16"
    dtype = "uint16" if is_uint16 else "float32"
    nodata: Any = 0 if is_uint16 else FLOAT_NODATA
    num_threads = num_threads or io_workers()
    index = {b: i for i, b in enumerate(bands)}
    stats = [BandStats(height * width) for _ in bands]
    ndvi_stats = BandStats(height * width) if "B04" in index and "B08" in index else None
    t0 = time.perf_counter()

    with tempfile.TemporaryDirectory() as tmpdir:
        raw = Path(tmpdir) / "composite_raw.tif"
        profile = {
            "driver": "GTiff", "dtype": dtype, "count": len(bands), "width": width, "height": height,
            "crs": crs, "transform": transform, "nodata": nodata,
            "tiled": True, "blockxsize": 256, "blockysize": 256, "compress": "deflate",
            "predictor": 2 if is_uint16 else 3, "num_threads": str(num_threads), "bigtiff": "IF_SAFER",
        }
        with rasterio.open(raw, "w", **profile) as dst:
            for i, band in enumerate(bands, start=1):
                dst.set_band_description(i, BAND_TO_ASSET[band].description)
            for strip, combined in strips:
                outside = None
                if clip_geom is not None:
                    outside = geometry_mask(
                        [clip_geom], out_shape=(strip.n_rows, width),
                        transform=window_transform(strip.window, transform),
                    )
                out = np.zeros((len(bands), strip.n_rows, width), dtype=dtype)
                for i, band in enumerate(bands):
                    arr = combined[band]
                    if outside is not None:
                        arr[outside] = np.nan
                    valid = ~np.isnan(arr)
                    if is_uint16:
                        vals = np.where(valid, np.rint(np.clip(arr, 0.0001, 1.0) * 10000.0), 0.0).astype(np.uint16)
                    else:
                        vals = np.where(valid, arr, FLOAT_NODATA).astype(np.float32)
                    out[i] = vals
                    stats[i].update(vals[valid])
                if ndvi_stats is not None:
                    nir, red = combined["B08"], combined["B04"]
                    denom = nir + red
                    keep = ~np.isnan(denom) & (denom > 0.0002)
                    ndvi_stats.update(((nir - red)[keep] / denom[keep]).astype(np.float32))
                dst.write(out, window=strip.window)
        size_bytes = finalize_cog(raw, out_path, dtype, num_threads)

    return {
        "valid_percent": stats[0].valid_percent,
        "bands": [s.as_dict() for s in stats],
        "ndvi": ndvi_stats.as_dict() if ndvi_stats is not None else None,
        "size_bytes": size_bytes,
        "elapsed_seconds": round(time.perf_counter() - t0, 2),
    }


def write_band_cog(
    array: np.ndarray,
    grid: Grid,
    out_path: Path,
    description: str,
    num_threads: Optional[int] = None,
    overview_resampling: Optional[str] = None,
) -> int:
    """Tulis satu array float32 penuh di memori (NaN = nodata) menjadi COG satu band (nodata -9999)."""
    crs, transform, height, width = grid
    if array.shape != (height, width):
        raise ValueError(f"Bentuk array {array.shape} tidak sesuai grid {(height, width)}.")
    dtype = array.dtype.name
    with tempfile.TemporaryDirectory() as tmpdir:
        raw = Path(tmpdir) / "band_raw.tif"
        profile = {
            "driver": "GTiff", "dtype": dtype, "count": 1, "width": width, "height": height,
            "crs": crs, "transform": transform, "nodata": FLOAT_NODATA,
            "tiled": True, "blockxsize": 256, "blockysize": 256, "compress": "deflate", "predictor": 3,
        }
        with rasterio.open(raw, "w", **profile) as dst:
            dst.write(np.where(np.isnan(array), FLOAT_NODATA, array).astype(np.float32), 1)
            dst.set_band_description(1, description)
        return finalize_cog(raw, out_path, dtype, num_threads, overview_resampling)


# ----------------------------------------------------------------- MinIO, HTTP, STAC
WORKER_VERSION = "2.0.0"

COLLECTION_META = {
    "scenes": (
        "Sentinel-2 L2A Scene COGs",
        "Satu scene Sentinel-2 L2A per Item: Multi-Band COG bebas awan pada grid 10 m "
        "(uint16 skala 0.0001, nodata 0).",
        "multiband",
    ),
    "composites": (
        "Sentinel-2 L2A Composite COGs",
        "Composite nanmedian multi-scene per periode: Multi-Band COG bebas awan pada grid 10 m.",
        "multiband",
    ),
    "alerts": (
        "Deforestation Delta COGs",
        "Selisih indeks (T1 - T0) NDVI/NBR per AOI (float32, nodata -9999) beserta poligon alert (GeoJSON).",
        "ndvi_delta",
    ),
}


def upload_to_minio(local_path: Path, object_key: str) -> str:
    endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    access_key = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    secret_key = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
    bucket = os.getenv("MINIO_BUCKET", "deforest-cogs")
    content_type = {".tif": "image/tiff", ".tiff": "image/tiff", ".geojson": GEOJSON_TYPE}.get(
        Path(local_path).suffix.lower(), "application/octet-stream"
    )
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    last: Optional[BaseException] = None
    for attempt in range(3):
        try:
            s3.upload_file(str(local_path), bucket, object_key, ExtraArgs={"ContentType": content_type})
            return f"s3://{bucket}/{object_key}"
        except Exception as exc:
            last = exc
            if attempt == 2:
                break
            time.sleep(2 ** attempt)
    raise RuntimeError(f"Upload MinIO gagal untuk {object_key}: {last}") from last


def public_url_for(local_path) -> Optional[str]:
    """URL yang bisa diunduh publik (nginx /exports/) bila file berada di bawah OUT_DIR."""
    base = os.getenv("PUBLIC_WEB_URL", "").strip().rstrip("/") or "http://localhost:8088"
    try:
        rel = Path(local_path).resolve().relative_to(OUT_DIR.resolve()).as_posix()
    except ValueError:
        return None
    return f"{base}/exports/{rel}"


def http_json(
    method: str, url: str, payload: Any = None, timeout: int = 60,
    content_type: str = "application/json", attempts: int = 3,
) -> Tuple[int, str]:
    """HTTP + JSON dengan ulangan pada error 5xx/jaringan; mengembalikan (status, body)."""
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    last_error = "tanpa respons"
    for attempt in range(attempts):
        req = urllib.request.Request(
            url, data=data, method=method, headers={"Content-Type": content_type, "Accept": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            if exc.code < 500 or attempt == attempts - 1:
                return exc.code, body
            last_error = f"HTTP {exc.code}"
        except OSError as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            if attempt == attempts - 1:
                break
        time.sleep(1.5 * (attempt + 1))
    return 599, last_error


def collection_definition(kind: str, collection_id: str, bbox: BBox, temporal: Sequence[Optional[str]]) -> dict:
    title, description, _ = COLLECTION_META[kind]

    def asset(title_: str, type_: str) -> dict:
        return {"type": type_, "roles": ["data"], "title": title_}

    if kind == "alerts":
        item_assets = {
            "ndvi_delta": asset("NDVI delta (T1 - T0)", COG_TYPE),
            "nbr_delta": asset("NBR delta (T1 - T0)", COG_TYPE),
            "alerts": asset("Poligon alert deforestasi", GEOJSON_TYPE),
        }
    else:
        item_assets = {"multiband": asset("Multi-Band COG", COG_TYPE)}
    return {
        "type": "Collection",
        "id": collection_id,
        "stac_version": "1.0.0",
        "stac_extensions": [ITEM_ASSETS_EXTENSION],
        "title": title,
        "description": description,
        "license": "proprietary",
        "extent": {"spatial": {"bbox": [list(bbox)]}, "temporal": {"interval": [list(temporal)]}},
        "item_assets": item_assets,
        "links": [],
    }


def ensure_collection(
    kind: str, stac_api_url: str, bbox: Optional[BBox] = None, start: Optional[str] = None, end: Optional[str] = None
) -> str:
    """Pastikan koleksi lokal ada; mengembalikan id koleksi."""
    collection_id = collection_ids()[kind]
    base = stac_api_url.rstrip("/")
    status, body = http_json("GET", f"{base}/collections/{collection_id}")
    if status == 200:
        return collection_id
    if status != 404:
        raise RuntimeError(f"Gagal cek koleksi STAC '{collection_id}': HTTP {status} {body[:200]}")
    payload = collection_definition(kind, collection_id, list(bbox or [-180.0, -90.0, 180.0, 90.0]), [start, end])
    status, body = http_json("POST", f"{base}/collections", payload)
    if status not in (200, 201, 409):
        raise RuntimeError(f"Gagal membuat STAC Collection '{collection_id}': HTTP {status} - {body[:300]}")
    return collection_id


def publish_stac_item(stac_api_url: str, item: dict) -> str:
    """POST item; bila sudah ada (409) maka PUT. Gagal bila status akhir bukan 2xx."""
    base = stac_api_url.rstrip("/")
    collection_url = f"{base}/collections/{urllib.parse.quote(item['collection'], safe='')}/items"
    item_url = f"{collection_url}/{urllib.parse.quote(item['id'], safe='')}"
    status, body = http_json("POST", collection_url, item)
    if status == 409:
        status, body = http_json("PUT", item_url, item)
    if status not in (200, 201):
        raise RuntimeError(f"Gagal publish STAC Item '{item['id']}': HTTP {status} - {body[:900]}")
    return item_url


def _open_bound(value: Any) -> bool:
    return value is None or str(value).strip() in ("..", "") or str(value).startswith(("+", "-Inf", "inf", "Inf"))


def extend_collection_extent(stac_api_url: str, collection_id: str, bbox: BBox, start: str, end: str) -> bool:
    """Perluas extent koleksi (best effort) agar mencakup Item baru."""
    base = stac_api_url.rstrip("/")
    status, body = http_json("GET", f"{base}/collections/{collection_id}")
    if status != 200:
        return False
    try:
        current = json.loads(body).get("extent") or {}
    except ValueError:
        return False
    boxes = [[float(v) for v in box] for box in ((current.get("spatial") or {}).get("bbox") or []) if len(box) == 4]
    boxes.append(list(bbox))
    merged = [min(b[0] for b in boxes), min(b[1] for b in boxes), max(b[2] for b in boxes), max(b[3] for b in boxes)]
    starts = [i[0] for i in ((current.get("temporal") or {}).get("interval") or []) if len(i) == 2 and not _open_bound(i[0])]
    ends = [i[1] for i in ((current.get("temporal") or {}).get("interval") or []) if len(i) == 2 and not _open_bound(i[1])]
    new_start = min(starts + [start]) if starts else start
    new_end = max(ends + [end]) if ends else end
    payload = {"id": collection_id, "extent": {"spatial": {"bbox": [merged]}, "temporal": {"interval": [[new_start, new_end]]}}}
    status, _ = http_json("PATCH", f"{base}/collections/{collection_id}", payload, content_type="application/merge-patch+json")
    return status in (200, 201, 204)


def _attach_alternate(asset: dict, public_href: Optional[str]) -> dict:
    if public_href:
        scheme = urllib.parse.urlsplit(public_href).scheme or "https"
        asset["alternate"] = {scheme: {"href": public_href, "type": asset["type"]}}
    return asset


def eo_bands(bands: Sequence[str]) -> List[dict]:
    return [
        {
            "name": band,
            "common_name": BAND_TO_ASSET[band].asset,
            "description": BAND_TO_ASSET[band].description,
            "center_wavelength": BAND_TO_ASSET[band].center_wavelength,
            "full_width_half_max": BAND_TO_ASSET[band].full_width_half_max,
        }
        for band in bands
    ]


def raster_bands(bands: Sequence[str], scale_mode: str, band_stats: Optional[Sequence[Optional[dict]]] = None) -> List[dict]:
    out = []
    for i, _band in enumerate(bands):
        if scale_mode == "uint16":
            entry = {"data_type": "uint16", "nodata": 0, "spatial_resolution": 10, "scale": 0.0001, "offset": 0.0}
        else:
            entry = {"data_type": "float32", "nodata": FLOAT_NODATA, "spatial_resolution": 10, "scale": 1.0, "offset": 0.0}
        stats = band_stats[i] if band_stats is not None and i < len(band_stats) else None
        if stats:
            entry["statistics"] = stats
        out.append(entry)
    return out


def multiband_asset(
    href: str,
    bands: Sequence[str],
    scale_mode: str,
    band_stats: Optional[Sequence[Optional[dict]]] = None,
    public_href: Optional[str] = None,
    title: Optional[str] = None,
) -> dict:
    asset = {
        "href": href,
        "type": COG_TYPE,
        "title": title or f"Sentinel-2 Multi-Band COG ({','.join(bands)})",
        "roles": ["data"],
        "eo:bands": eo_bands(bands),
        "raster:bands": raster_bands(bands, scale_mode, band_stats),
    }
    return _attach_alternate(asset, public_href)


def float_asset(href: str, title: str, public_href: Optional[str] = None, resolution: int = 10) -> dict:
    asset = {
        "href": href,
        "type": COG_TYPE,
        "title": title,
        "roles": ["data"],
        "raster:bands": [{"data_type": "float32", "nodata": FLOAT_NODATA, "spatial_resolution": resolution, "scale": 1.0, "offset": 0.0}],
    }
    return _attach_alternate(asset, public_href)


def geojson_asset(href: str, title: str, public_href: Optional[str] = None) -> dict:
    asset = {"href": href, "type": GEOJSON_TYPE, "title": title, "roles": ["data"]}
    return _attach_alternate(asset, public_href)


def lineage_summary(lineage: Dict[str, Any]) -> str:
    """Ringkasan satu baris untuk `processing:lineage` (skema ekstensi processing: harus string)."""
    parts = [str(lineage.get("method") or "processed by deforest-worker")]
    params = lineage.get("parameters") or {}
    scenes = lineage.get("scenes")
    if isinstance(scenes, list) and scenes:
        parts.append(f"{len(scenes)} scene")
    elif isinstance(scenes, dict):
        parts.extend(f"{label} {len(items)} scene" for label, items in scenes.items() if isinstance(items, list) and items)
    if params.get("cloud_mask_mode"):
        parts.append(f"cloud mask {params['cloud_mask_mode']}")
    if params.get("bands"):
        parts.append("bands " + ",".join(params["bands"]))
    source = lineage.get("source") or {}
    if source.get("collection"):
        parts.append(f"source {source.get('api', 'STAC')} ({source['collection']})")
    stats = lineage.get("statistics") or {}
    if stats.get("alerts") is not None:
        parts.append(f"{stats['alerts']} alert polygons ({stats.get('alert_area_ha')} ha)")
    return "; ".join(parts)


def build_raster_item(
    item_id: str,
    collection_id: str,
    stac_api_url: str,
    grid: Grid,
    datetime_utc: datetime,
    *,
    assets: Dict[str, dict],
    start: Optional[datetime] = None,
    end: Optional[datetime] = None,
    bbox_4326: Optional[BBox] = None,
    cloud_cover: Optional[float] = None,
    platforms: Optional[Sequence[str]] = None,
    lineage: Optional[dict] = None,
    extra_links: Optional[Sequence[dict]] = None,
) -> dict:
    """STAC Item yang self-describing: deklarasi ekstensi, proyeksi grid, rentang waktu, href yang bisa diunduh."""
    crs, transform, height, width = grid
    minx, miny, maxx, maxy = bbox_4326 or grid_bbox_4326(grid)
    base = stac_api_url.rstrip("/")
    collection_url = f"{base}/collections/{urllib.parse.quote(collection_id, safe='')}"
    properties: Dict[str, Any] = {
        "datetime": iso_utc(datetime_utc),
        "created": iso_utc(datetime.now(timezone.utc)),
        "platform": ",".join(sorted(set(platforms))) if platforms else "sentinel-2",
        "constellation": "sentinel-2",
        "instruments": ["msi"],
        "processing:level": "L2A",
        "processing:facility": "deforest-worker",
        "processing:software": {
            "deforest-worker": WORKER_VERSION,
            "rasterio": rasterio.__version__,
            "numpy": np.__version__,
        },
        "proj:shape": [height, width],
        "proj:transform": [float(v) for v in transform[:6]] + [0.0, 0.0, 1.0],
    }
    try:
        epsg = rasterio.crs.CRS.from_user_input(crs).to_epsg()
    except (rasterio.errors.CRSError, TypeError, ValueError):
        epsg = None
    if epsg:
        properties["proj:epsg"] = epsg
    if start is not None:
        properties["start_datetime"] = iso_utc(start)
    if end is not None:
        properties["end_datetime"] = iso_utc(end)
    if cloud_cover is not None:
        properties["eo:cloud_cover"] = round(float(cloud_cover), 2)
    if lineage is not None:
        properties["processing:lineage"] = lineage_summary(lineage)
        properties["deforest:provenance"] = lineage
    return {
        "type": "Feature",
        "stac_version": "1.0.0",
        "stac_extensions": list(STAC_EXTENSIONS),
        "id": item_id,
        "collection": collection_id,
        "bbox": [minx, miny, maxx, maxy],
        "geometry": {
            "type": "Polygon",
            "coordinates": [[[minx, miny], [maxx, miny], [maxx, maxy], [minx, maxy], [minx, miny]]],
        },
        "properties": properties,
        "assets": assets,
        "links": [
            {"rel": "root", "href": f"{base}/", "type": "application/json"},
            {"rel": "parent", "href": collection_url, "type": "application/json"},
            {"rel": "collection", "href": collection_url, "type": "application/json"},
        ] + list(extra_links or []),
    }


def scene_times(scenes: Sequence[Scene]) -> Tuple[Optional[datetime], Optional[datetime]]:
    times = sorted(scene.datetime for scene in scenes if scene.datetime is not None)
    return (times[0], times[-1]) if times else (None, None)


def mean_cloud_cover(scenes: Sequence[Scene]) -> Optional[float]:
    values = [float(s.cloud_cover) for s in scenes if s.cloud_cover is not None]
    return round(sum(values) / len(values), 2) if values else None


def scene_platforms(scenes: Sequence[Scene]) -> List[str]:
    return sorted({str((s.item.properties or {}).get("platform") or "sentinel-2") for s in scenes})


def build_composite_item(
    *,
    item_id: str,
    collection_id: str,
    grid: Grid,
    scenes: Sequence[Scene],
    bands: Sequence[str],
    scale_mode: str,
    stats: Dict[str, Any],
    s3_uri: str,
    public_href: Optional[str],
    parameters: Dict[str, Any],
) -> dict:
    """STAC Item composite: rentang waktu dari scene nyata, cloud cover rata-rata input, lineage lengkap."""
    start, end = scene_times(scenes)
    when = end or start or datetime.now(timezone.utc)
    ndvi = stats.get("ndvi") or {}
    lineage = {
        "method": "per-band nanmedian composite of cloud-masked scenes on a common 10 m grid",
        "source": {"api": upstream_stac_url(), "collection": upstream_collection()},
        "parameters": {"bands": list(bands), "scale_mode": scale_mode, **parameters},
        "scenes": [scene_record(scene) for scene in scenes],
        "statistics": {
            "valid_percent": stats.get("valid_percent"),
            "ndvi_mean": ndvi.get("mean"),
            "ndvi_valid_percent": ndvi.get("valid_percent"),
            "cog_size_bytes": stats.get("size_bytes"),
        },
    }
    links = [
        {
            "rel": "derived_from",
            "href": f"{upstream_stac_url()}/collections/{upstream_collection()}/items/{scene.id}",
            "type": "application/geo+json",
        }
        for scene in scenes
    ]
    return build_raster_item(
        item_id, collection_id, local_stac_url(), grid, when,
        assets={
            "multiband": multiband_asset(s3_uri, bands, scale_mode, stats.get("bands"), public_href)
        },
        start=start,
        end=end,
        bbox_4326=grid_bbox_4326(grid),
        cloud_cover=mean_cloud_cover(scenes),
        platforms=scene_platforms(scenes),
        lineage=lineage,
        extra_links=links,
    )


def require_db_url() -> str:
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        raise RuntimeError("DATABASE_URL belum diset.")
    return db_url


def register_scene_row(
    *,
    item_id: str,
    collection: str,
    acquired_at: str,
    cloud_cover: Optional[float],
    ndvi_mean: Optional[float],
    s3_uri: str,
    size_bytes: int,
    elapsed_seconds: float,
    bbox_4326: BBox,
) -> None:
    minx, miny, maxx, maxy = bbox_4326
    with psycopg.connect(require_db_url()) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO sentinel_scenes (
                    item_id, collection, acquired_at, cloud_cover,
                    ndvi_mean, cog_s3_uri, cog_size_bytes, elapsed_seconds, geom
                )
                VALUES (
                    %s, %s, %s, %s,
                    %s, %s, %s, %s, ST_MakeEnvelope(%s, %s, %s, %s, 4326)
                )
                ON CONFLICT (item_id) DO UPDATE SET
                    collection = EXCLUDED.collection,
                    acquired_at = EXCLUDED.acquired_at,
                    cloud_cover = EXCLUDED.cloud_cover,
                    ndvi_mean = EXCLUDED.ndvi_mean,
                    cog_s3_uri = EXCLUDED.cog_s3_uri,
                    cog_size_bytes = EXCLUDED.cog_size_bytes,
                    elapsed_seconds = EXCLUDED.elapsed_seconds,
                    geom = EXCLUDED.geom
                """,
                (
                    item_id, collection, acquired_at, cloud_cover, ndvi_mean, s3_uri,
                    size_bytes, elapsed_seconds, minx, miny, maxx, maxy,
                ),
            )
        conn.commit()


# ----------------------------------------------------------------- CLI: satu scene -> COG
def main() -> None:
    parser = argparse.ArgumentParser(description="Stream Sentinel-2 L2A -> Multi-Band COG -> MinIO + pgSTAC")
    parser.add_argument("--bbox", default=os.getenv("DEFAULT_BBOX", "113.85,-2.25,113.95,-2.15"))
    parser.add_argument("--start", default=os.getenv("DEFAULT_START_DATE", "2025-01-01"))
    parser.add_argument("--end", default=os.getenv("DEFAULT_END_DATE", "2025-12-31"))
    parser.add_argument("--cloud", type=float, default=float(os.getenv("DEFAULT_MAX_CLOUD", "30")))
    parser.add_argument("--limit", type=int, default=1, help="Jumlah scene terbaik yang diproses")
    parser.add_argument("--bands", default=",".join(DEFAULT_BANDS), help="Band Multi-Band COG, dipisah koma")
    parser.add_argument("--cloud-mask-mode", choices=CLOUD_MASK_MODES, default="scl_cloud_prob")
    parser.add_argument("--cloud-prob-threshold", type=int, default=20, help="Ambang cloud probability 0-100")
    parser.add_argument("--cloud-buffer-px", type=int, default=5, help="Buffer dilasi awan/bayangan (piksel 10 m)")
    parser.add_argument("--max-pixels", type=int, default=max_aoi_pixels(), help="Batas piksel 10 m per AOI")
    parser.add_argument("--out-dir", default=str(OUT_DIR), help="Direktori output lokal COG")
    parser.add_argument("--io-workers", type=int, default=io_workers(), help="Thread baca remote (paralel I/O)")
    parser.add_argument("--dry-run", action="store_true", help="Hanya simpan lokal, skip upload MinIO & pgSTAC")
    args = parser.parse_args()

    t_start = time.perf_counter()
    bbox = parse_bbox(args.bbox)
    bands = normalize_bands(str(args.bands).split(","))
    assert_aoi_size(bbox, args.max_pixels)
    if args.limit < 1 or args.io_workers < 1:
        parser.error("--limit dan --io-workers minimal 1")

    print("=== STAC Query (Multi-Band) ===")
    print(f"API      : {upstream_stac_url()}")
    print(f"Koleksi  : {upstream_collection()}")
    print(f"BBOX     : {bbox}")
    print(f"Rentang  : {args.start} s/d {args.end} (max cloud {args.cloud}%)")
    print(f"Band     : {','.join(bands)} | Mask: {args.cloud_mask_mode} | I/O threads: {args.io_workers}")

    catalog = open_catalog()
    found = find_candidates(catalog, bbox, args.start, args.end, args.cloud, max(args.limit * 4, args.limit + 3))
    if not found.items:
        print("Tidak ada scene Sentinel-2 yang cocok. Coba perluas rentang tanggal atau naikkan --cloud.")
        return
    anchor = next((item for item in found.items if "red" in (item.assets or {})), None)
    if anchor is None:
        raise RuntimeError("Tidak ada scene dengan band B04 (anchor grid).")
    grid = grid_for_bbox(anchor.assets["red"].href, bbox)
    _, _, height, width = grid
    if height * width > args.max_pixels:
        raise RuntimeError(f"Grid hasil ({width}x{height} px) melebihi batas {args.max_pixels} piksel.")
    print(
        f"Ditemukan {len(found.items)} kandidat (urutan: {found.method}) | "
        f"grid {width}x{height} px | {found.duplicates} duplikat akuisisi dibuang"
    )

    notes: List[str] = []
    stac_url = local_stac_url()
    collection_id = collection_ids()["scenes"]
    out_dir = Path(args.out_dir)
    with ThreadPoolExecutor(max_workers=args.io_workers) as pool:
        scenes = rank_candidates(found.items, bands, grid, args.limit, pool, notes=notes)
        if not scenes:
            raise RuntimeError("Tidak ada scene dengan band yang dibutuhkan. " + " ".join(notes))
        mode_used = resolve_cloud_mask(
            {"scenes": scenes}, args.cloud_mask_mode, grid, args.cloud_prob_threshold, pool, notes
        )
        print(f"Memproses {len(scenes)} scene terbaik | cloud mask: {mode_used}")
        if not args.dry_run:
            ensure_collection("scenes", stac_url, grid_bbox_4326(grid))
        strip_rows = choose_strip_rows(height, width, len(bands) + 2)

        for scene in scenes:
            when = scene.datetime.date() if scene.datetime is not None else "-"
            cloud = f"{scene.cloud_cover:.1f}" if scene.cloud_cover is not None else "-"
            print(f"--- Scene: {scene.id} | Tanggal: {when} | Cloud: {cloud}% | Valid AOI: {scene.aoi_valid_pct}% ---")
            out_path = out_dir / f"{scene.id}_multiband.tif"
            stats = write_composite_cog(
                out_path, bands, grid,
                reflectance_composite(
                    [scene], grid, bands, args.cloud_prob_threshold, args.cloud_buffer_px, pool, strip_rows
                ),
            )
            ndvi = (stats["ndvi"] or {}).get("mean")
            print(
                f"  Selesai dalam {stats['elapsed_seconds']}s | Ukuran COG: {stats['size_bytes'] / (1024 * 1024):.2f} MB | "
                f"Valid pixel: {stats['valid_percent']}% | NDVI mean: {ndvi}"
            )
            if args.dry_run:
                print(f"  [dry-run] Disimpan lokal di: {out_path}")
                continue

            s3_uri = upload_to_minio(out_path, f"multiband/{scene.id}_multiband.tif")
            item = build_raster_item(
                scene.id, collection_id, stac_url, grid, scene.datetime or datetime.now(timezone.utc),
                assets={
                    "multiband": multiband_asset(
                        s3_uri, bands, "uint16", stats["bands"], public_url_for(out_path)
                    )
                },
                bbox_4326=grid_bbox_4326(grid),
                cloud_cover=scene.cloud_cover,
                platforms=scene_platforms([scene]),
                lineage={
                    "method": "single-scene reflectance bands on a common 10 m grid",
                    "source": {"api": upstream_stac_url(), "collection": upstream_collection(), "item": scene.id},
                    "parameters": {
                        "bands": list(bands),
                        "cloud_mask_mode": mode_used,
                        "cloud_prob_threshold": args.cloud_prob_threshold,
                        "cloud_buffer_px": args.cloud_buffer_px,
                        "scale_mode": "uint16",
                        "io_workers": args.io_workers,
                    },
                    "scenes": [scene_record(scene)],
                    "statistics": {
                        "ndvi": stats["ndvi"],
                        "valid_percent": stats["valid_percent"],
                        "cog_size_bytes": stats["size_bytes"],
                    },
                },
                extra_links=[
                    {
                        "rel": "derived_from",
                        "href": f"{upstream_stac_url()}/collections/{upstream_collection()}/items/{scene.id}",
                        "type": "application/geo+json",
                    }
                ],
            )
            register_scene_row(
                item_id=scene.id,
                collection=collection_id,
                acquired_at=item["properties"]["datetime"],
                cloud_cover=scene.cloud_cover,
                ndvi_mean=ndvi,
                s3_uri=s3_uri,
                size_bytes=stats["size_bytes"],
                elapsed_seconds=stats["elapsed_seconds"],
                bbox_4326=tuple(item["bbox"]),
            )
            item_url = publish_stac_item(stac_url, item)
            extend_collection_extent(
                stac_url, collection_id, tuple(item["bbox"]),
                item["properties"]["datetime"], item["properties"]["datetime"],
            )
            print(f"  MinIO    : {s3_uri}")
            print(f"  STAC Item: {item_url}")

    for note in notes:
        print(f"  Catatan: {note}")
    print(
        f"Selesai dalam {round(time.perf_counter() - t_start, 2)}s (peak RSS {peak_rss_mb()} MB). "
        f"Buka WebGIS di {os.getenv('PUBLIC_WEB_URL', 'http://localhost:8088') or 'http://localhost:8088'}."
    )


if __name__ == "__main__":
    main()
