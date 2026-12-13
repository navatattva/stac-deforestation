"""
Multi-Index Deforestation Change Detection (Sentinel-2 L2A) — Tanpa GEE/GCS/GeoServer.

Satu aturan mask untuk baseline (T0) dan terbaru (T1), semua band rapat ke satu grid 10 m:
  1. Reflektansi BOA dari scale/offset per asset (PB 04.00+ offset -0.1), clamp [0.0001, 1.0].
  2. Mask awan/bayangan SCL + cloud probability (bila tersedia) dengan buffer dilasi.
  3. Composite nanmedian per indeks (NDVI, NBR, NDMI) per periode, diproses per strip.
  4. Konsensus multi-indeks: hutan di T0 & penurunan di T1 & NDVI T1 rendah.
  5. Sieve + closing + simplifikasi -> poligon ke PostGIS (`deforestation_alerts`), GeoJSON,
     dan STAC Item (delta COG + alert) di koleksi delta.
"""

from __future__ import annotations

import argparse
import json
import os
import time
import warnings
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np
import psycopg
from rasterio.enums import Resampling
from rasterio.features import shapes, sieve
from rasterio.warp import transform_geom
from rasterio.windows import from_bounds
from shapely.geometry import mapping, shape
from shapely.geometry.base import BaseGeometry

from download_sentinel_cog import (
    CLOUD_MASK_MODES,
    KEY_CLOUD,
    KEY_SCL,
    SCL_CLOUD_SHADOW,
    SCL_INVALID,
    Scene,
    Grid,
    assert_aoi_size,
    binary_dilate,
    binary_erode,
    build_raster_item,
    choose_strip_rows,
    composite_strips,
    ensure_collection,
    extend_collection_extent,
    find_candidates,
    float_asset,
    geojson_asset,
    grid_bbox_4326,
    grid_for_bbox,
    io_workers,
    local_stac_url,
    open_catalog,
    parse_bbox,
    peak_rss_mb,
    public_url_for,
    publish_stac_item,
    rank_candidates,
    require_db_url,
    resolve_cloud_mask,
    scene_platforms,
    scene_record,
    scene_times,
    slugify,
    upstream_collection,
    upstream_stac_url,
    upload_to_minio,
    write_band_cog,
)

INDEX_BANDS = ("B03", "B04", "B08", "B11", "B12")
INDICES = ("ndvi", "nbr", "ndmi")
DEFAULT_MAX_PIXELS = 16_000_000
ALERT_FIELDS = ("severity", "area_ha", "ndvi_delta", "nbr_delta", "ndmi_delta", "baseline_ndvi", "latest_ndvi")


def norm_diff(a: np.ndarray, b: np.ndarray) -> np.ndarray:
    denom = a + b
    with np.errstate(divide="ignore", invalid="ignore"):
        out = np.where(denom > 0.0002, (a - b) / denom, np.nan)
    return np.clip(out, -1.0, 1.0).astype(np.float32, copy=False)


def index_plan(scene: Scene, cloud_buffer_px: int) -> List[tuple]:
    reqs = [(band, scene.band_hrefs[band], Resampling.bilinear, 0) for band in INDEX_BANDS]
    if scene.scl_href:
        reqs.append((KEY_SCL, scene.scl_href, Resampling.nearest, cloud_buffer_px))
    if scene.cloud_mask == "scl+prob" and scene.cloud_href:
        reqs.append((KEY_CLOUD, scene.cloud_href, Resampling.bilinear, cloud_buffer_px))
    return reqs


def index_prepare(
    scene: Scene, strip, arrays: Dict[str, np.ndarray], prob_threshold: int, buffer_px: int, water_mndwi: float
) -> Dict[str, np.ndarray]:
    """Indeks NDVI/NBR/NDMI satu strip; NaN pada awan, buffer awan, air, dan nodata band."""
    refl: Dict[str, np.ndarray] = {}
    for band in INDEX_BANDS:
        raw = arrays[band]
        scale, offset = scene.scale_offset[band]
        value = raw.astype(np.float32)
        if scale != 1.0:
            value *= scale
        if offset:
            value += offset
        np.clip(value, 0.0001, 1.0, out=value)
        value[raw == 0] = np.nan
        refl[band] = value

    scl, cloud = arrays.get(KEY_SCL), arrays.get(KEY_CLOUD)
    invalid = np.zeros((strip.n_rows, strip.width), dtype=bool)
    if scl is not None or cloud is not None:
        wide = (scl if scl is not None else cloud).shape
        bad = np.isin(scl, SCL_INVALID) if scl is not None else np.zeros(wide, dtype=bool)
        cloudy = np.isin(scl, SCL_CLOUD_SHADOW) if scl is not None else np.zeros(wide, dtype=bool)
        if cloud is not None:
            cloudy |= cloud > prob_threshold
        invalid |= strip.crop(bad) | strip.crop(binary_dilate(cloudy, buffer_px))
    water = norm_diff(refl["B03"], refl["B11"]) > water_mndwi
    if scl is not None:
        water |= strip.crop(scl == 6)
    invalid |= water
    if scene.extra_mask_small is not None:
        rows, cols = scene.small_index((None, None, strip.height, strip.width))
        invalid |= scene.extra_mask_small[np.ix_(rows[strip.row_off:strip.row_off + strip.n_rows], cols)]

    out = {
        "ndvi": norm_diff(refl["B08"], refl["B04"]),
        "nbr": norm_diff(refl["B08"], refl["B12"]),
        "ndmi": norm_diff(refl["B08"], refl["B11"]),
    }
    for arr in out.values():
        arr[invalid] = np.nan
    return out


def composite_indices(
    scenes: List[Scene],
    grid: Grid,
    pool: Optional[ThreadPoolExecutor],
    prob_threshold: int,
    buffer_px: int,
    water_mndwi: float,
    on_strip=None,
) -> Dict[str, np.ndarray]:
    _, _, height, width = grid
    out = {key: np.full((height, width), np.nan, dtype=np.float32) for key in INDICES}
    strips = composite_strips(
        scenes, grid,
        lambda scene: index_plan(scene, buffer_px),
        lambda scene, strip, arrays: index_prepare(scene, strip, arrays, prob_threshold, buffer_px, water_mndwi),
        pool=pool,
        strip_rows=choose_strip_rows(height, width, len(scenes) * (len(INDEX_BANDS) + 2)),
        on_strip=on_strip,
    )
    for strip, combined in strips:
        rows = slice(strip.row_off, strip.row_off + strip.n_rows)
        for key in INDICES:
            out[key][rows] = combined[key]
    return out


def largest_polygon(geom: BaseGeometry) -> Optional[BaseGeometry]:
    """Kolom `geom` bertipe Polygon: ambil bagian poligon terluas bila hasilnya multi-part."""
    if geom.geom_type == "Polygon" and not geom.is_empty:
        return geom
    if geom.geom_type in ("MultiPolygon", "GeometryCollection"):
        parts = [g for g in geom.geoms if g.geom_type == "Polygon" and not g.is_empty]
        if parts:
            return max(parts, key=lambda g: g.area)
    return None


def _finite(value: float) -> Optional[float]:
    return round(float(value), 4) if value is not None and np.isfinite(value) else None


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
    cleaned = sieve(mask.astype(np.uint8), size=25, connectivity=8).astype(bool)
    cleaned = binary_erode(binary_dilate(cleaned, 1), 1)
    cleaned = sieve(cleaned.astype(np.uint8), size=25, connectivity=8).astype(bool)

    alerts = []
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        for geom_utm, val in shapes(cleaned.astype(np.uint8), mask=cleaned, transform=transform):
            if val != 1:
                continue
            poly_utm = largest_polygon(shape(geom_utm))
            if poly_utm is None:
                continue
            area_ha = poly_utm.area / 10000.0
            if area_ha < min_area_ha:
                continue

            poly_simple = poly_utm.simplify(simplify_m, preserve_topology=True)
            if poly_simple.is_empty or not poly_simple.is_valid:
                poly_simple = largest_polygon(poly_utm.buffer(0))
            if poly_simple is None or poly_simple.is_empty:
                continue

            minx, miny, maxx, maxy = poly_utm.bounds
            win = from_bounds(minx, miny, maxx, maxy, transform=transform)
            r0 = max(0, int(win.row_off))
            c0 = max(0, int(win.col_off))
            r1 = min(delta_ndvi.shape[0], r0 + max(1, int(win.height)))
            c1 = min(delta_ndvi.shape[1], c0 + max(1, int(win.width)))
            sub_mask = cleaned[r0:r1, c0:c1]

            def _mean(arr: np.ndarray, _r0=r0, _r1=r1, _c0=c0, _c1=c1) -> float:
                values = arr[_r0:_r1, _c0:_c1][sub_mask]
                return float(np.nanmean(values)) if values.size and np.isfinite(values).any() else float("nan")

            m_dndvi, m_dnbr, m_dndmi = _mean(delta_ndvi), _mean(delta_nbr), _mean(delta_ndmi)
            if m_dndvi <= -0.40 and m_dnbr <= -0.35:
                severity = "high"
            elif m_dndvi <= -0.30 and m_dnbr <= -0.25:
                severity = "medium"
            else:
                severity = "low"

            alerts.append({
                "area_ha": round(area_ha, 2),
                "ndvi_delta": _finite(m_dndvi),
                "nbr_delta": _finite(m_dnbr),
                "ndmi_delta": _finite(m_dndmi),
                "baseline_ndvi": _finite(_mean(base_ndvi)),
                "latest_ndvi": _finite(_mean(latest_ndvi)),
                "severity": severity,
                "geom_4326": transform_geom(crs, "EPSG:4326", mapping(poly_simple), precision=6),
            })

    alerts.sort(key=lambda a: a["area_ha"], reverse=True)
    return alerts


def export_geojson(alerts: List[dict], aoi_name: str, detected_date: str, out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    features = [
        {
            "type": "Feature",
            "id": idx,
            "properties": {
                "id": idx,
                "aoi_name": aoi_name,
                "detected_date": detected_date,
                **{key: a[key] for key in ALERT_FIELDS},
            },
            "geometry": a["geom_4326"],
        }
        for idx, a in enumerate(alerts, start=1)
    ]
    fc = {"type": "FeatureCollection", "name": f"{aoi_name}_deforestation_alerts", "features": features}
    out_path.write_text(json.dumps(fc), encoding="utf-8")


def save_alerts_postgis(alerts: List[dict], aoi_name: str, detected_date: str, source_item_id: Optional[str]) -> int:
    with psycopg.connect(require_db_url()) as conn:
        with conn.cursor() as cur:
            for column in ("nbr_delta", "ndmi_delta", "baseline_ndvi", "latest_ndvi"):
                cur.execute(f"ALTER TABLE deforestation_alerts ADD COLUMN IF NOT EXISTS {column} DOUBLE PRECISION")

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
                        aoi_name, source_item_id, detected_date,
                        a["ndvi_delta"], a["nbr_delta"], a["ndmi_delta"], a["baseline_ndvi"], a["latest_ndvi"],
                        a["severity"], a["area_ha"], json.dumps(a["geom_4326"]),
                    ),
                )
        conn.commit()
    return len(alerts)


def build_alert_item(
    *,
    collection_id: str,
    aoi_name: str,
    grid: Grid,
    base_scenes: List[Scene],
    latest_scenes: List[Scene],
    when: datetime,
    s3_uris: Dict[str, str],
    local_paths: Dict[str, Path],
    mode_used: str,
    parameters: dict,
    stats: dict,
) -> dict:
    slug = slugify(aoi_name, "aoi")
    start, end = scene_times(base_scenes + latest_scenes)
    assets = {
        "ndvi_delta": float_asset(s3_uris["ndvi_delta"], "NDVI delta (T1 - T0)", public_url_for(local_paths["ndvi_delta"])),
        "nbr_delta": float_asset(s3_uris["nbr_delta"], "NBR delta (T1 - T0)", public_url_for(local_paths["nbr_delta"])),
        "alerts": geojson_asset(s3_uris["alerts"], "Poligon alert deforestasi", public_url_for(local_paths["alerts"])),
    }
    return build_raster_item(
        f"{slug}-{when.date().isoformat()}", collection_id, local_stac_url(), grid, when,
        assets=assets, start=start, end=end, bbox_4326=grid_bbox_4326(grid),
        platforms=scene_platforms(base_scenes + latest_scenes),
        lineage={
            "method": "multi-index change detection on nanmedian composites",
            "source": {"api": upstream_stac_url(), "collection": upstream_collection()},
            "parameters": {"cloud_mask_mode": mode_used, **parameters},
            "scenes": {
                "baseline": [scene_record(s) for s in base_scenes],
                "latest": [scene_record(s) for s in latest_scenes],
            },
            "statistics": stats,
        },
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Multi-Index Deforestation Detection (NDVI + NBR + NDMI)")
    parser.add_argument("--bbox", default=os.getenv("DEFAULT_BBOX", "113.85,-2.25,113.95,-2.15"))
    parser.add_argument("--aoi-name", default="kalimantan-sample")
    parser.add_argument("--baseline-start", default="2021-01-01")
    parser.add_argument("--baseline-end", default="2022-12-31")
    parser.add_argument("--latest-start", default="2025-01-01")
    parser.add_argument("--latest-end", default="2025-12-31")
    parser.add_argument("--max-cloud", type=float, default=30.0)
    parser.add_argument("--scenes-per-period", type=int, default=4)
    parser.add_argument("--cloud-mask-mode", choices=CLOUD_MASK_MODES, default="scl_cloud_prob")
    parser.add_argument("--cloud-prob-threshold", type=int, default=20, help="Ambang cloud probability 0-100")
    parser.add_argument("--cloud-buffer-px", type=int, default=5, help="Buffer dilasi awan/bayangan (piksel 10 m)")
    parser.add_argument("--baseline-min-ndvi", type=float, default=0.60)
    parser.add_argument("--baseline-min-nbr", type=float, default=0.45)
    parser.add_argument("--baseline-min-ndmi", type=float, default=0.15)
    parser.add_argument("--drop-ndvi", type=float, default=-0.25)
    parser.add_argument("--drop-nbr", type=float, default=-0.20)
    parser.add_argument("--drop-ndmi", type=float, default=-0.15)
    parser.add_argument("--latest-max-ndvi", type=float, default=0.55)
    parser.add_argument("--water-mndwi", type=float, default=0.0, help="Piksel dengan MNDWI di atas nilai ini dimasker sebagai air")
    parser.add_argument("--min-area-ha", type=float, default=0.5)
    parser.add_argument("--max-pixels", type=int, default=DEFAULT_MAX_PIXELS, help="Batas piksel 10 m (proses full di memori)")
    parser.add_argument("--out-dir", default=os.getenv("OUT_DIR", "/data/output"))
    parser.add_argument("--io-workers", type=int, default=io_workers(), help="Thread baca remote (paralel I/O)")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    t_start = time.perf_counter()
    bbox = parse_bbox(args.bbox)
    assert_aoi_size(bbox, args.max_pixels)
    if args.scenes_per_period < 1 or args.io_workers < 1:
        parser.error("--scenes-per-period dan --io-workers minimal 1")

    print("=== Multi-Index Deforestation Detection (NDVI + NBR + NDMI) ===")
    print(f"AOI      : {args.aoi_name} | BBOX: {bbox}")
    print(f"Baseline : {args.baseline_start} s/d {args.baseline_end}")
    print(f"Terbaru  : {args.latest_start} s/d {args.latest_end}")
    print(
        f"Rule     : Forest(NDVI>={args.baseline_min_ndvi}, NBR>={args.baseline_min_nbr}, NDMI>={args.baseline_min_ndmi}) "
        f"& Drop(dNDVI<={args.drop_ndvi}, dNBR<={args.drop_nbr}, dNDMI<={args.drop_ndmi}) "
        f"& LatestNDVI<={args.latest_max_ndvi} | Min {args.min_area_ha} ha"
    )

    catalog = open_catalog()
    wanted = max(args.scenes_per_period * 4, args.scenes_per_period + 3)
    found_base = find_candidates(catalog, bbox, args.baseline_start, args.baseline_end, args.max_cloud, wanted)
    found_latest = find_candidates(catalog, bbox, args.latest_start, args.latest_end, args.max_cloud, wanted)
    if not found_base.items or not found_latest.items:
        raise RuntimeError(
            f"Scene kurang (baseline={len(found_base.items)}, terbaru={len(found_latest.items)}). "
            "Perluas tanggal atau naikkan --max-cloud."
        )
    anchor = next((item for item in found_base.items + found_latest.items if "red" in (item.assets or {})), None)
    if anchor is None:
        raise RuntimeError("Tidak ada scene dengan band B04 (anchor grid).")
    grid = grid_for_bbox(anchor.assets["red"].href, bbox)
    crs, transform, height, width = grid
    if height * width > args.max_pixels:
        raise RuntimeError(f"Grid hasil ({width}x{height} px) melebihi batas {args.max_pixels} piksel; perkecil bbox.")

    notes: List[str] = []
    with ThreadPoolExecutor(max_workers=args.io_workers) as pool:
        base_scenes = rank_candidates(found_base.items, INDEX_BANDS, grid, args.scenes_per_period, pool, notes=notes)
        latest_scenes = rank_candidates(found_latest.items, INDEX_BANDS, grid, args.scenes_per_period, pool, notes=notes)
        if not base_scenes or not latest_scenes:
            raise RuntimeError("Tidak ada scene dengan band yang dibutuhkan. " + " ".join(notes))
        mode_used = resolve_cloud_mask(
            {"baseline": base_scenes, "latest": latest_scenes}, args.cloud_mask_mode, grid,
            args.cloud_prob_threshold, pool, notes,
        )

        def show(label: str, scenes: List[Scene]) -> None:
            for scene in scenes:
                when = scene.datetime.date() if scene.datetime is not None else "-"
                cloud = f"{scene.cloud_cover:.1f}" if scene.cloud_cover is not None else "-"
                print(f"    - {scene.id} ({when}, cloud {cloud}%, valid AOI {scene.aoi_valid_pct}%, mask {scene.cloud_mask})")

        print(f"\n[1/4] Composite baseline ({len(base_scenes)} scene) | grid {width}x{height} px | mask: {mode_used}")
        show("baseline", base_scenes)
        base = composite_indices(
            base_scenes, grid, pool, args.cloud_prob_threshold, args.cloud_buffer_px, args.water_mndwi
        )

        print(f"\n[2/4] Composite terbaru ({len(latest_scenes)} scene)")
        show("latest", latest_scenes)
        latest = composite_indices(
            latest_scenes, grid, pool, args.cloud_prob_threshold, args.cloud_buffer_px, args.water_mndwi
        )

    delta_ndvi = (latest["ndvi"] - base["ndvi"]).astype(np.float32)
    delta_nbr = (latest["nbr"] - base["nbr"]).astype(np.float32)
    delta_ndmi = (latest["ndmi"] - base["ndmi"]).astype(np.float32)

    valid_both = np.ones((height, width), dtype=bool)
    for key in INDICES:
        valid_both &= np.isfinite(base[key]) & np.isfinite(latest[key])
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

    print("\n[3/4] Analisis Multi-Indeks & Vektorisasi:")
    print(f"  Valid overlap   : {np.count_nonzero(valid_both):,} / {deforest_mask.size:,} px")
    print(f"  Area hutan base : {np.count_nonzero(valid_both & was_forest):,} px")
    print(f"  Piksel loss     : {np.count_nonzero(deforest_mask):,} px")

    alerts = polygonize_alerts(
        deforest_mask, delta_ndvi, delta_nbr, delta_ndmi, base["ndvi"], latest["ndvi"], crs, transform, args.min_area_ha
    )
    total_ha = round(sum(a["area_ha"] for a in alerts), 2)
    by_sev = {s: sum(1 for a in alerts if a["severity"] == s) for s in ("high", "medium", "low")}
    print(
        f"  Poligon bersih  : {len(alerts)} poligon (total {total_ha} ha) | "
        f"High={by_sev['high']}, Med={by_sev['medium']}, Low={by_sev['low']}"
    )

    latest_times = [s.datetime for s in latest_scenes if s.datetime is not None]
    when = max(latest_times) if latest_times else datetime.now(timezone.utc)
    detected_date = when.date().isoformat()
    slug = slugify(args.aoi_name, "aoi")
    out_dir = Path(args.out_dir)
    paths = {
        "ndvi_delta": out_dir / f"{slug}_ndvi_delta.tif",
        "nbr_delta": out_dir / f"{slug}_nbr_delta.tif",
        "alerts": out_dir / f"{slug}_deforestation_alerts.geojson",
    }
    export_geojson(alerts, args.aoi_name, detected_date, paths["alerts"])
    s1 = write_band_cog(delta_ndvi, grid, paths["ndvi_delta"], "NDVI_DELTA")
    s2 = write_band_cog(delta_nbr, grid, paths["nbr_delta"], "NBR_DELTA")
    print(f"  GeoJSON vektor  : {paths['alerts']} ({paths['alerts'].stat().st_size / 1024:.1f} KB)")
    print(f"  Delta COGs      : NDVI ({s1 / 1024:.1f} KB) | NBR ({s2 / 1024:.1f} KB)")
    for note in notes:
        print(f"  Catatan: {note}")

    if not args.dry_run:
        print("\n[4/4] Upload ke MinIO, simpan PostGIS & publish STAC ...")
        s3_uris = {
            "ndvi_delta": upload_to_minio(paths["ndvi_delta"], f"delta/{slug}_ndvi_delta.tif"),
            "nbr_delta": upload_to_minio(paths["nbr_delta"], f"delta/{slug}_nbr_delta.tif"),
            "alerts": upload_to_minio(paths["alerts"], f"delta/{slug}_deforestation_alerts.geojson"),
        }
        stac_url = local_stac_url()
        alerts_collection = ensure_collection("alerts", stac_url, grid_bbox_4326(grid))
        item = build_alert_item(
            collection_id=alerts_collection,
            aoi_name=args.aoi_name, grid=grid, base_scenes=base_scenes, latest_scenes=latest_scenes, when=when,
            s3_uris=s3_uris, local_paths=paths, mode_used=mode_used,
            parameters={
                "baseline": [args.baseline_start, args.baseline_end],
                "latest": [args.latest_start, args.latest_end],
                "max_cloud": args.max_cloud,
                "cloud_prob_threshold": args.cloud_prob_threshold,
                "cloud_buffer_px": args.cloud_buffer_px,
                "thresholds": {
                    "baseline_min_ndvi": args.baseline_min_ndvi, "baseline_min_nbr": args.baseline_min_nbr,
                    "baseline_min_ndmi": args.baseline_min_ndmi, "drop_ndvi": args.drop_ndvi,
                    "drop_nbr": args.drop_nbr, "drop_ndmi": args.drop_ndmi,
                    "latest_max_ndvi": args.latest_max_ndvi, "water_mndwi": args.water_mndwi,
                    "min_area_ha": args.min_area_ha,
                },
            },
            stats={"alerts": len(alerts), "alert_area_ha": total_ha, "severity": by_sev},
        )

        source_id: Optional[str] = latest_scenes[0].id
        with psycopg.connect(require_db_url()) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM sentinel_scenes WHERE item_id = %s", (source_id,))
                if cur.fetchone() is None:
                    source_id = None
        saved = save_alerts_postgis(alerts, slug, detected_date, source_id)
        item_url = publish_stac_item(stac_url, item)
        extend_collection_extent(
            stac_url, alerts_collection, tuple(item["bbox"]),
            item["properties"]["start_datetime"], item["properties"]["end_datetime"],
        )
        print(f"  MinIO           : {s3_uris['ndvi_delta']} & {s3_uris['nbr_delta']}")
        print(f"  PostGIS alerts  : {saved} poligon tersimpan (aoi_name={slug}, detected_date={detected_date})")
        print(f"  STAC Item       : {item_url}")

    web = os.getenv("PUBLIC_WEB_URL", "http://localhost:8088") or "http://localhost:8088"
    print(f"\nSelesai dalam {round(time.perf_counter() - t_start, 2)}s (peak RSS {peak_rss_mb()} MB). Muat ulang {web}.")


if __name__ == "__main__":
    main()
