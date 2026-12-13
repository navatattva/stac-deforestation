"""
Multi-Index Deforestation Change Detection (Sentinel-2 L2A) — Tanpa GEE/GCS/GeoServer.

Perbaikan akurasi untuk hutan tropis (Kalimantan/Sumatera/Papua):
  1. Radiometric clamping [0.0001, 1.0] agar Sentinel-2 PB 04.00+ (offset -0.1) tidak
     menghasilkan reflektansi negatif / NDVI meledak di piksel gelap.
  2. Cloud & shadow buffer dilation (+50 m / 5 piksel) untuk membuang halo tepi awan.
  3. Water masking (SCL=6 + MNDWI > 0) agar genangan gambut/sungai tidak terdeteksi
     sebagai deforestasi.
  4. Konsensus Multi-Indeks (NDVI + NBR + NDMI) dengan band SWIR1 (B11) & SWIR2 (B12)
     untuk membedakan pembukaan hutan asli dari kabut tipis atau perubahan musiman.
  5. Morphological sieve & closing + simplifikasi geometri (5 m) -> poligon vektor rapi
     ke PostGIS (`deforestation_alerts`) dan file GeoJSON (`output/*.geojson`).
"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
import time
from pathlib import Path
from typing import List, Tuple

import numpy as np
import psycopg
import rasterio
from dotenv import load_dotenv
from numpy.lib.stride_tricks import sliding_window_view
from pystac_client import Client
from rasterio.enums import Resampling
from rasterio.features import shapes, sieve
from rasterio.warp import transform_bounds, transform_geom
from rasterio.windows import from_bounds
from rio_cogeo.cogeo import cog_translate
from rio_cogeo.profiles import cog_profiles
from shapely.geometry import mapping, shape

from download_sentinel_cog import _get_scale_offset, parse_bbox, upload_to_minio

load_dotenv()

CLOUD_SHADOW_SCL = (3, 8, 9, 10)   # Cloud shadow, cloud med/high, cirrus
ALWAYS_INVALID_SCL = (0, 1, 2, 11) # Nodata, saturated, dark cast, snow/ice


def binary_dilate(mask: np.ndarray, radius: int) -> np.ndarray:
    if radius <= 0:
        return mask
    k = 2 * radius + 1
    padded = np.pad(mask.astype(bool), radius, mode="constant", constant_values=False)
    windows = sliding_window_view(padded, (k, k))
    return windows.any(axis=(-2, -1))


def binary_erode(mask: np.ndarray, radius: int) -> np.ndarray:
    if radius <= 0:
        return mask
    k = 2 * radius + 1
    padded = np.pad(mask.astype(bool), radius, mode="constant", constant_values=False)
    windows = sliding_window_view(padded, (k, k))
    return windows.all(axis=(-2, -1))


def search_best_items(
    catalog: Client,
    bbox: Tuple[float, float, float, float],
    start: str,
    end: str,
    max_cloud: float,
    limit: int,
) -> List:
    search = catalog.search(
        collections=["sentinel-2-l2a"],
        bbox=bbox,
        datetime=f"{start}/{end}",
        query={"eo:cloud_cover": {"lt": max_cloud}},
        max_items=40,
    )
    items = list(search.items())
    items.sort(key=lambda i: i.properties.get("eo:cloud_cover", 100.0))
    return items[:limit]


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


def _to_reflectance(raw: np.ndarray, asset) -> np.ndarray:
    scale, offset = _get_scale_offset(asset)
    # Clamp reflektansi ke [0.0001, 1.0] agar offset PB 04.00+ (-0.1) tidak membuat nilai negatif
    return np.clip(raw.astype(np.float32) * scale + offset, 0.0001, 1.0)


def _norm_diff(a: np.ndarray, b: np.ndarray) -> np.ndarray:
    denom = a + b
    with np.errstate(divide="ignore", invalid="ignore"):
        idx = np.where(denom > 0.0002, (a - b) / denom, np.nan).astype(np.float32)
    return np.clip(idx, -1.0, 1.0)


def read_scene_indices(item, bbox_4326: Tuple[float, float, float, float], ref_grid=None, cloud_buffer_px: int = 5):
    """Stream 6 band (green, red, nir, swir16, swir22, scl) -> NDVI, NBR, NDMI bersih awan & air."""
    if ref_grid is None:
        red_raw, ref_grid = _read_asset_band(item.assets["red"], bbox_4326, target_shape=None)
    else:
        red_raw, _ = _read_asset_band(item.assets["red"], bbox_4326, target_shape=ref_grid[2], resampling=Resampling.bilinear)

    target_shape = ref_grid[2]
    green_raw, _ = _read_asset_band(item.assets["green"], bbox_4326, target_shape=target_shape, resampling=Resampling.bilinear)
    nir_raw, _ = _read_asset_band(item.assets["nir"], bbox_4326, target_shape=target_shape, resampling=Resampling.bilinear)
    swir16_raw, _ = _read_asset_band(item.assets["swir16"], bbox_4326, target_shape=target_shape, resampling=Resampling.bilinear)
    swir22_raw, _ = _read_asset_band(item.assets["swir22"], bbox_4326, target_shape=target_shape, resampling=Resampling.bilinear)
    scl_raw, _ = _read_asset_band(item.assets["scl"], bbox_4326, target_shape=target_shape, resampling=Resampling.nearest)

    green = _to_reflectance(green_raw, item.assets["green"])
    red = _to_reflectance(red_raw, item.assets["red"])
    nir = _to_reflectance(nir_raw, item.assets["nir"])
    swir16 = _to_reflectance(swir16_raw, item.assets["swir16"])
    swir22 = _to_reflectance(swir22_raw, item.assets["swir22"])

    ndvi = _norm_diff(nir, red)
    nbr = _norm_diff(nir, swir22)
    ndmi = _norm_diff(nir, swir16)
    mndwi = _norm_diff(green, swir16)

    # Mask awan + dilasi buffer (+50 m) untuk menghilangkan tepi awan & bayangan
    cloud_core = np.isin(scl_raw, CLOUD_SHADOW_SCL)
    cloud_buffered = binary_dilate(cloud_core, cloud_buffer_px)

    # Mask air permanen/genangan gambut (SCL=6 atau MNDWI > 0)
    water_mask = (scl_raw == 6) | (mndwi > 0.0)

    nodata_mask = (
        np.isin(scl_raw, ALWAYS_INVALID_SCL)
        | (red_raw == 0)
        | (nir_raw == 0)
        | (swir16_raw == 0)
        | (swir22_raw == 0)
    )
    invalid = cloud_buffered | water_mask | nodata_mask

    for arr in (ndvi, nbr, ndmi):
        arr[invalid] = np.nan

    return {"ndvi": ndvi, "nbr": nbr, "ndmi": ndmi}, ref_grid


def build_multi_index_composite(
    items: List,
    bbox_4326: Tuple[float, float, float, float],
    ref_grid=None,
    cloud_buffer_px: int = 5,
):
    stacks = {"ndvi": [], "nbr": [], "ndmi": []}
    for item in items:
        pb = item.properties.get("s2:processing_baseline", "?")
        print(f"    - {item.id} ({item.datetime.date()}, cloud {item.properties.get('eo:cloud_cover'):.1f}%, PB {pb})")
        indices, ref_grid = read_scene_indices(item, bbox_4326, ref_grid=ref_grid, cloud_buffer_px=cloud_buffer_px)
        for k in stacks:
            stacks[k].append(indices[k])

    composites = {}
    with np.errstate(all="ignore"):
        for k in stacks:
            composites[k] = np.nanmedian(np.stack(stacks[k], axis=0), axis=0).astype(np.float32)
    return composites, ref_grid


def write_cog(array: np.ndarray, crs, transform, out_path: Path, description: str) -> int:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmpdir:
        raw_tif = Path(tmpdir) / "raw.tif"
        profile = {
            "driver": "GTiff",
            "dtype": "float32",
            "count": 1,
            "width": array.shape[1],
            "height": array.shape[0],
            "crs": crs,
            "transform": transform,
            "nodata": np.nan,
            "compress": "deflate",
        }
        with rasterio.open(raw_tif, "w", **profile) as dst:
            dst.write(array, 1)
            dst.set_band_description(1, description)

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
    return out_path.stat().st_size


def polygonize_alerts(
    mask: np.ndarray,
    delta_ndvi: np.ndarray,
    delta_nbr: np.ndarray,
    delta_ndmi: np.ndarray,
    base_ndvi: np.ndarray,
    latest_ndvi: np.ndarray,
    crs,
    transform,
    min_area_ha: float,
    simplify_m: float = 5.0,
) -> List[dict]:
    # 1. Sieve buang noise < 25 piksel (0.25 ha) + closing 1 piksel agar celah kecil menyatu
    cleaned = sieve(mask.astype(np.uint8), size=25, connectivity=8).astype(bool)
    cleaned = binary_erode(binary_dilate(cleaned, 1), 1)
    cleaned = sieve(cleaned.astype(np.uint8), size=25, connectivity=8).astype(bool)

    alerts = []
    for geom_utm, val in shapes(cleaned.astype(np.uint8), mask=cleaned, transform=transform):
        if val != 1:
            continue
        poly_utm = shape(geom_utm)
        area_ha = poly_utm.area / 10000.0
        if area_ha < min_area_ha:
            continue

        # Simplifikasi 5 meter di UTM agar poligon vektor halus & ringan
        poly_simple = poly_utm.simplify(simplify_m, preserve_topology=True)
        if poly_simple.is_empty or not poly_simple.is_valid:
            poly_simple = poly_utm.buffer(0)

        minx, miny, maxx, maxy = poly_utm.bounds
        win = from_bounds(minx, miny, maxx, maxy, transform=transform).round_offsets().round_lengths()
        r0 = max(0, int(win.row_off))
        c0 = max(0, int(win.col_off))
        r1 = min(delta_ndvi.shape[0], r0 + max(1, int(win.height)))
        c1 = min(delta_ndvi.shape[1], c0 + max(1, int(win.width)))
        sub_mask = cleaned[r0:r1, c0:c1]

        def _mean(arr):
            v = arr[r0:r1, c0:c1][sub_mask]
            return float(np.nanmean(v)) if v.size > 0 else float(np.nanmean(arr[r0:r1, c0:c1]))

        m_dndvi = _mean(delta_ndvi)
        m_dnbr = _mean(delta_nbr)
        m_dndmi = _mean(delta_ndmi)
        m_base = _mean(base_ndvi)
        m_latest = _mean(latest_ndvi)

        if m_dndvi <= -0.40 and m_dnbr <= -0.35:
            severity = "high"
        elif m_dndvi <= -0.30 and m_dnbr <= -0.25:
            severity = "medium"
        else:
            severity = "low"

        geom_4326 = transform_geom(crs, "EPSG:4326", mapping(poly_simple), precision=6)
        alerts.append({
            "area_ha": round(area_ha, 2),
            "ndvi_delta": round(m_dndvi, 4),
            "nbr_delta": round(m_dnbr, 4),
            "ndmi_delta": round(m_dndmi, 4),
            "baseline_ndvi": round(m_base, 4),
            "latest_ndvi": round(m_latest, 4),
            "severity": severity,
            "geom_4326": geom_4326,
        })

    alerts.sort(key=lambda a: a["area_ha"], reverse=True)
    return alerts


def export_geojson(alerts: List[dict], aoi_name: str, detected_date: str, out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    features = []
    for idx, a in enumerate(alerts, start=1):
        features.append({
            "type": "Feature",
            "id": idx,
            "properties": {
                "id": idx,
                "aoi_name": aoi_name,
                "detected_date": detected_date,
                "severity": a["severity"],
                "area_ha": a["area_ha"],
                "ndvi_delta": a["ndvi_delta"],
                "nbr_delta": a["nbr_delta"],
                "ndmi_delta": a["ndmi_delta"],
                "baseline_ndvi": a["baseline_ndvi"],
                "latest_ndvi": a["latest_ndvi"],
            },
            "geometry": a["geom_4326"],
        })
    fc = {"type": "FeatureCollection", "name": f"{aoi_name}_deforestation_alerts", "features": features}
    out_path.write_text(json.dumps(fc), encoding="utf-8")


def save_alerts_postgis(alerts: List[dict], aoi_name: str, detected_date: str, source_item_id: str | None) -> int:
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        raise RuntimeError("DATABASE_URL belum diset.")

    with psycopg.connect(db_url) as conn:
        with conn.cursor() as cur:
            # Pastikan kolom multi-indeks tersedia
            cur.execute("ALTER TABLE deforestation_alerts ADD COLUMN IF NOT EXISTS nbr_delta DOUBLE PRECISION")
            cur.execute("ALTER TABLE deforestation_alerts ADD COLUMN IF NOT EXISTS ndmi_delta DOUBLE PRECISION")
            cur.execute("ALTER TABLE deforestation_alerts ADD COLUMN IF NOT EXISTS baseline_ndvi DOUBLE PRECISION")
            cur.execute("ALTER TABLE deforestation_alerts ADD COLUMN IF NOT EXISTS latest_ndvi DOUBLE PRECISION")

            cur.execute("DELETE FROM deforestation_alerts WHERE aoi_name = %s", (aoi_name,))
            for a in alerts:
                cur.execute(
                    """
                    INSERT INTO deforestation_alerts (
                        aoi_name, source_item_id, detected_date,
                        ndvi_delta, nbr_delta, ndmi_delta, baseline_ndvi, latest_ndvi,
                        severity, area_ha, geom
                    )
                    VALUES (
                        %s, %s, %s,
                        %s, %s, %s, %s, %s,
                        %s, %s, ST_SetSRID(ST_GeomFromGeoJSON(%s), 4326)
                    )
                    """,
                    (
                        aoi_name,
                        source_item_id,
                        detected_date,
                        a["ndvi_delta"],
                        a["nbr_delta"],
                        a["ndmi_delta"],
                        a["baseline_ndvi"],
                        a["latest_ndvi"],
                        a["severity"],
                        a["area_ha"],
                        json.dumps(a["geom_4326"]),
                    ),
                )
        conn.commit()
    return len(alerts)


def main():
    parser = argparse.ArgumentParser(description="Multi-Index Deforestation Detection (NDVI + NBR + NDMI)")
    parser.add_argument("--bbox", default=os.getenv("DEFAULT_BBOX", "113.85,-2.25,113.95,-2.15"))
    parser.add_argument("--aoi-name", default="kalimantan-sample")
    parser.add_argument("--baseline-start", default="2021-01-01")
    parser.add_argument("--baseline-end", default="2022-12-31")
    parser.add_argument("--latest-start", default="2025-01-01")
    parser.add_argument("--latest-end", default="2025-12-31")
    parser.add_argument("--max-cloud", type=float, default=30.0)
    parser.add_argument("--scenes-per-period", type=int, default=4)
    parser.add_argument("--cloud-buffer-px", type=int, default=5, help="Buffer dilasi awan/bayangan (piksel 10m)")
    parser.add_argument("--baseline-min-ndvi", type=float, default=0.60)
    parser.add_argument("--baseline-min-nbr", type=float, default=0.45)
    parser.add_argument("--baseline-min-ndmi", type=float, default=0.15)
    parser.add_argument("--drop-ndvi", type=float, default=-0.25)
    parser.add_argument("--drop-nbr", type=float, default=-0.20)
    parser.add_argument("--drop-ndmi", type=float, default=-0.15)
    parser.add_argument("--latest-max-ndvi", type=float, default=0.55)
    parser.add_argument("--min-area-ha", type=float, default=0.5)
    parser.add_argument("--out-dir", default="/data/output")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    t0 = time.perf_counter()
    bbox = parse_bbox(args.bbox)
    stac_url = os.getenv("STAC_API_URL", "https://earth-search.aws.element84.com/v1")
    catalog = Client.open(stac_url)

    print("=== Multi-Index Deforestation Detection (NDVI + NBR + NDMI) ===")
    print(f"AOI      : {args.aoi_name} | BBOX: {bbox}")
    print(f"Baseline : {args.baseline_start} s/d {args.baseline_end}")
    print(f"Terbaru  : {args.latest_start} s/d {args.latest_end}")
    print(
        f"Rule     : Forest(NDVI>={args.baseline_min_ndvi}, NBR>={args.baseline_min_nbr}, NDMI>={args.baseline_min_ndmi}) "
        f"& Drop(dNDVI<={args.drop_ndvi}, dNBR<={args.drop_nbr}, dNDMI<={args.drop_ndmi}) "
        f"& LatestNDVI<={args.latest_max_ndvi} | Min {args.min_area_ha} ha\n"
    )

    baseline_items = search_best_items(catalog, bbox, args.baseline_start, args.baseline_end, args.max_cloud, args.scenes_per_period)
    latest_items = search_best_items(catalog, bbox, args.latest_start, args.latest_end, args.max_cloud, args.scenes_per_period)

    if not baseline_items or not latest_items:
        raise RuntimeError(f"Scene kurang (baseline={len(baseline_items)}, latest={len(latest_items)}).")

    print(f"[1/4] Composite baseline ({len(baseline_items)} scene, 6 band + cloud buffer {args.cloud_buffer_px*10}m):")
    base, ref_grid = build_multi_index_composite(baseline_items, bbox, cloud_buffer_px=args.cloud_buffer_px)

    print(f"\n[2/4] Composite terbaru ({len(latest_items)} scene, 6 band + cloud buffer {args.cloud_buffer_px*10}m):")
    latest, _ = build_multi_index_composite(latest_items, bbox, ref_grid=ref_grid, cloud_buffer_px=args.cloud_buffer_px)

    crs, transform, _ = ref_grid
    delta_ndvi = (latest["ndvi"] - base["ndvi"]).astype(np.float32)
    delta_nbr = (latest["nbr"] - base["nbr"]).astype(np.float32)
    delta_ndmi = (latest["ndmi"] - base["ndmi"]).astype(np.float32)

    valid_both = (
        ~np.isnan(base["ndvi"]) & ~np.isnan(latest["ndvi"])
        & ~np.isnan(base["nbr"]) & ~np.isnan(latest["nbr"])
        & ~np.isnan(base["ndmi"]) & ~np.isnan(latest["ndmi"])
    )

    was_forest = (
        (base["ndvi"] >= args.baseline_min_ndvi)
        & (base["nbr"] >= args.baseline_min_nbr)
        & (base["ndmi"] >= args.baseline_min_ndmi)
    )
    true_loss = (
        (delta_ndvi <= args.drop_ndvi)
        & (delta_nbr <= args.drop_nbr)
        & (delta_ndmi <= args.drop_ndmi)
        & (latest["ndvi"] <= args.latest_max_ndvi)
    )
    deforest_mask = valid_both & was_forest & true_loss

    print(f"\n[3/4] Analisis Multi-Indeks & Vektorisasi:")
    print(f"  Valid overlap   : {np.count_nonzero(valid_both):,} / {delta_ndvi.size:,} px")
    print(f"  Area hutan base : {np.count_nonzero(valid_both & was_forest):,} px")
    print(f"  Piksel loss     : {np.count_nonzero(deforest_mask):,} px")

    alerts = polygonize_alerts(
        deforest_mask, delta_ndvi, delta_nbr, delta_ndmi, base["ndvi"], latest["ndvi"],
        crs, transform, args.min_area_ha,
    )
    total_ha = round(sum(a["area_ha"] for a in alerts), 2)
    by_sev = {s: sum(1 for a in alerts if a["severity"] == s) for s in ("high", "medium", "low")}
    print(f"  Poligon bersih  : {len(alerts)} poligon (total {total_ha} ha) | High={by_sev['high']}, Med={by_sev['medium']}, Low={by_sev['low']}")

    out_dir = Path(args.out_dir)
    detected_date = latest_items[0].datetime.date().isoformat()

    ndvi_delta_path = out_dir / f"{args.aoi_name}_ndvi_delta.tif"
    nbr_delta_path = out_dir / f"{args.aoi_name}_nbr_delta.tif"
    geojson_path = out_dir / f"{args.aoi_name}_deforestation_alerts.geojson"

    s1 = write_cog(delta_ndvi, crs, transform, ndvi_delta_path, "NDVI_DELTA")
    s2 = write_cog(delta_nbr, crs, transform, nbr_delta_path, "NBR_DELTA")
    export_geojson(alerts, args.aoi_name, detected_date, geojson_path)

    print(f"  GeoJSON vektor  : {geojson_path} ({geojson_path.stat().st_size/1024:.1f} KB)")
    print(f"  Delta COGs      : NDVI ({s1/1024:.1f} KB) | NBR ({s2/1024:.1f} KB)")

    if not args.dry_run:
        print(f"\n[4/4] Upload ke MinIO & simpan ke PostGIS `deforestation_alerts`...")
        s3_ndvi = upload_to_minio(ndvi_delta_path, f"delta/{args.aoi_name}_ndvi_delta.tif")
        s3_nbr = upload_to_minio(nbr_delta_path, f"delta/{args.aoi_name}_nbr_delta.tif")
        source_id = latest_items[0].id
        with psycopg.connect(os.getenv("DATABASE_URL")) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM sentinel_scenes WHERE item_id = %s", (source_id,))
                if cur.fetchone() is None:
                    source_id = None
        saved = save_alerts_postgis(alerts, args.aoi_name, detected_date, source_id)
        print(f"  MinIO           : {s3_ndvi} & {s3_nbr}")
        print(f"  PostGIS alerts  : {saved} poligon tersimpan (detected_date={detected_date})")

    elapsed = round(time.perf_counter() - t0, 2)
    print(f"\nSelesai dalam {elapsed}s! Hard refresh http://localhost:8088 untuk melihat hasil vektor terbaru.")


if __name__ == "__main__":
    main()
