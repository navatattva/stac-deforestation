"""
Pipeline Sentinel-2 L2A -> Multi-Band COG (B02, B03, B04, B08, B11, B12) -> MinIO -> pgSTAC.
TANPA GEE, TANPA GCS, TANPA GeoServer.

Band di dalam Multi-Band COG (uint16, skala 0..10000, nodata=0, PB 04.00+ sudah di-harmonisasi):
  1: B02 (Blue)
  2: B03 (Green)
  3: B04 (Red)
  4: B08 (NIR)
  5: B11 (SWIR16)
  6: B12 (SWIR22)

Dengan 1 file Multi-Band COG ini, TiTiler-PgSTAC bisa merender on-the-fly:
  - True-Color RGB   : bidx=3,2,1 (B04, B03, B02)
  - SWIR Clearing    : bidx=5,4,3 (B11, B08, B04)
  - NDVI             : expression=(b4-b3)/(b4+b3)
  - NDMI             : expression=(b4-b5)/(b4+b5)
  - NBR              : expression=(b4-b6)/(b4+b6)
"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Tuple

import boto3
import numpy as np
import psycopg
import rasterio
from botocore.client import Config
from dotenv import load_dotenv
from pystac_client import Client
from rasterio.enums import Resampling
from rasterio.warp import transform_bounds
from rasterio.windows import from_bounds
from rio_cogeo.cogeo import cog_translate
from rio_cogeo.profiles import cog_profiles

load_dotenv()

# Kelas SCL (Scene Classification Layer) Sentinel-2 yang di-mask sebagai awan/invalid
INVALID_SCL_CLASSES = (0, 1, 3, 8, 9, 10, 11)

MULTIBAND_SPEC = [
    ("blue", "B02_Blue"),
    ("green", "B03_Green"),
    ("red", "B04_Red"),
    ("nir", "B08_NIR"),
    ("swir16", "B11_SWIR16"),
    ("swir22", "B12_SWIR22"),
]


def parse_bbox(raw: str) -> Tuple[float, float, float, float]:
    # Terima format koma maupun spasi (PowerShell memecah argumen koma yang tidak dikutip)
    parts = [float(p) for p in raw.replace(",", " ").split() if p.strip()]
    if len(parts) != 4:
        raise ValueError(f"Format bbox tidak valid: {raw}. Gunakan: min_lon,min_lat,max_lon,max_lat")
    return parts[0], parts[1], parts[2], parts[3]


def _get_scale_offset(asset) -> Tuple[float, float]:
    extra = asset.extra_fields or {}
    raster_bands = extra.get("raster:bands") or []
    if raster_bands:
        scale = float(raster_bands[0].get("scale", 1.0))
        offset = float(raster_bands[0].get("offset", 0.0))
        return scale, offset
    return 1.0, 0.0


def read_band_window(href: str, bbox_4326: Tuple[float, float, float, float], out_shape=None, resampling=Resampling.bilinear):
    """Membaca hanya jendela AOI dari COG remote via HTTP Range Request."""
    with rasterio.Env(
        GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",
        GDAL_HTTP_MERGE_CONSECUTIVE_RANGES="YES",
        CPL_VSIL_CURL_ALLOWED_EXTENSIONS=".tif,.tiff",
    ):
        with rasterio.open(href) as src:
            bounds_crs = transform_bounds("EPSG:4326", src.crs, *bbox_4326, densify_pts=21)
            window = from_bounds(*bounds_crs, transform=src.transform)
            window = window.round_offsets().round_lengths()
            window_transform = src.window_transform(window)

            if out_shape is not None:
                data = src.read(1, window=window, out_shape=out_shape, resampling=resampling, boundless=True, fill_value=0)
            else:
                data = src.read(1, window=window, boundless=True, fill_value=0)

            return data, window_transform, src.crs


def build_multiband_cog(item, bbox_4326: Tuple[float, float, float, float], out_path: Path) -> dict:
    """Stream B02, B03, B04, B08, B11, B12 + SCL -> harmonisasi reflektansi -> tulis 6-band COG."""
    t0 = time.perf_counter()

    print("  [1/3] Streaming 6 band (B02, B03, B04, B08, B11, B12) dari COG...")
    red_raw, transform, crs = read_band_window(item.assets["red"].href, bbox_4326)
    target_shape = red_raw.shape

    raw_bands = {"red": red_raw}
    for asset_key, _ in MULTIBAND_SPEC:
        if asset_key == "red":
            continue
        raw_bands[asset_key], _, _ = read_band_window(
            item.assets[asset_key].href, bbox_4326, out_shape=target_shape, resampling=Resampling.bilinear
        )

    print("  [2/3] Streaming SCL (cloud mask) & harmonisasi reflektansi...")
    scl_raw, _, _ = read_band_window(
        item.assets["scl"].href, bbox_4326, out_shape=target_shape, resampling=Resampling.nearest
    )

    invalid_mask = np.isin(scl_raw, INVALID_SCL_CLASSES) | (raw_bands["red"] == 0) | (raw_bands["nir"] == 0)

    scaled_stack = []
    refl = {}
    for asset_key, _ in MULTIBAND_SPEC:
        scale, offset = _get_scale_offset(item.assets[asset_key])
        # Harmonisasi PB 04.00+ (offset -0.1) ke reflektansi fisik [0.0001, 1.0] -> uint16 [1..10000], 0=nodata
        r = np.clip(raw_bands[asset_key].astype(np.float32) * scale + offset, 0.0001, 1.0)
        refl[asset_key] = r
        u16 = np.round(r * 10000.0).astype(np.uint16)
        u16[invalid_mask] = 0
        scaled_stack.append(u16)

    # Hitung statistik NDVI untuk metadata
    denom = refl["nir"] + refl["red"]
    with np.errstate(divide="ignore", invalid="ignore"):
        ndvi = np.where(denom > 0.0002, (refl["nir"] - refl["red"]) / denom, np.nan).astype(np.float32)
    ndvi[invalid_mask] = np.nan

    valid_pixels = int(np.count_nonzero(~invalid_mask))
    total_pixels = int(invalid_mask.size)
    ndvi_mean = float(np.nanmean(ndvi)) if valid_pixels > 0 else None

    print(f"  [3/3] Menulis 6-Band COG ({target_shape[1]}x{target_shape[0]} px, uint16 DEFLATE)...")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmpdir:
        raw_tif = Path(tmpdir) / "multiband_raw.tif"
        profile = {
            "driver": "GTiff",
            "dtype": "uint16",
            "count": len(MULTIBAND_SPEC),
            "width": target_shape[1],
            "height": target_shape[0],
            "crs": crs,
            "transform": transform,
            "nodata": 0,
            "compress": "deflate",
        }
        with rasterio.open(raw_tif, "w", **profile) as dst:
            for idx, ((_, desc), band_arr) in enumerate(zip(MULTIBAND_SPEC, scaled_stack), start=1):
                dst.write(band_arr, idx)
                dst.set_band_description(idx, desc)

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

    elapsed = round(time.perf_counter() - t0, 2)
    size_bytes = out_path.stat().st_size

    return {
        "ndvi_mean": round(ndvi_mean, 4) if ndvi_mean is not None else None,
        "valid_pixels": valid_pixels,
        "total_pixels": total_pixels,
        "valid_ratio_pct": round((valid_pixels / total_pixels) * 100, 1) if total_pixels else 0.0,
        "cog_size_bytes": size_bytes,
        "elapsed_seconds": elapsed,
    }


def upload_to_minio(local_path: Path, object_key: str) -> str:
    endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    access_key = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    secret_key = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
    bucket = os.getenv("MINIO_BUCKET", "deforest-cogs")

    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    s3.upload_file(
        str(local_path),
        bucket,
        object_key,
        ExtraArgs={"ContentType": "image/tiff"},
    )
    return f"s3://{bucket}/{object_key}"


def register_in_postgis(item, bbox_4326: Tuple[float, float, float, float], s3_uri: str, stats: dict) -> None:
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        raise RuntimeError("DATABASE_URL belum diset.")

    minx, miny, maxx, maxy = bbox_4326
    cloud_cover = item.properties.get("eo:cloud_cover")

    with psycopg.connect(db_url) as conn:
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
                    cloud_cover = EXCLUDED.cloud_cover,
                    ndvi_mean = EXCLUDED.ndvi_mean,
                    cog_s3_uri = EXCLUDED.cog_s3_uri,
                    cog_size_bytes = EXCLUDED.cog_size_bytes,
                    elapsed_seconds = EXCLUDED.elapsed_seconds,
                    geom = EXCLUDED.geom
                """,
                (
                    item.id,
                    item.collection_id,
                    item.datetime,
                    cloud_cover,
                    stats["ndvi_mean"],
                    s3_uri,
                    stats["cog_size_bytes"],
                    stats["elapsed_seconds"],
                    minx, miny, maxx, maxy,
                ),
            )
        conn.commit()


def _http_json(method: str, url: str, payload: dict | None = None) -> tuple[int, str]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def ensure_stac_collection(stac_api_url: str, collection_id: str) -> None:
    """Membuat STAC Collection lokal jika belum ada di stac-fastapi-pgstac."""
    base = stac_api_url.rstrip("/")
    status, _ = _http_json("GET", f"{base}/collections/{collection_id}")
    if status == 200:
        return

    collection = {
        "type": "Collection",
        "id": collection_id,
        "stac_version": "1.0.0",
        "title": "Sentinel-2 L2A Multi-Band COGs (B02,B03,B04,B08,B11,B12)",
        "description": "Cloud-masked Multi-Band Cloud-Optimized GeoTIFFs di MinIO lokal (tanpa GEE).",
        "license": "proprietary",
        "extent": {
            "spatial": {"bbox": [[95.0, -11.0, 141.0, 6.0]]},
            "temporal": {"interval": [["2021-01-01T00:00:00Z", None]]},
        },
        "links": [],
    }
    status, body = _http_json("POST", f"{base}/collections", collection)
    if status not in (200, 201, 409):
        raise RuntimeError(f"Gagal membuat STAC Collection '{collection_id}': HTTP {status} - {body}")


def publish_stac_item(
    stac_api_url: str,
    collection_id: str,
    item,
    bbox_4326: Tuple[float, float, float, float],
    s3_uri: str,
    stats: dict,
) -> str:
    """Mendaftarkan STAC Item Multi-Band COG (pointer ke MinIO) ke pgSTAC via STAC FastAPI."""
    base = stac_api_url.rstrip("/")
    minx, miny, maxx, maxy = bbox_4326
    dt_iso = item.datetime.isoformat().replace("+00:00", "Z")

    stac_item = {
        "type": "Feature",
        "stac_version": "1.0.0",
        "id": item.id,
        "collection": collection_id,
        "bbox": [minx, miny, maxx, maxy],
        "geometry": {
            "type": "Polygon",
            "coordinates": [[
                [minx, miny],
                [maxx, miny],
                [maxx, maxy],
                [minx, maxy],
                [minx, miny],
            ]],
        },
        "properties": {
            "datetime": dt_iso,
            "platform": item.properties.get("platform", "sentinel-2"),
            "eo:cloud_cover": item.properties.get("eo:cloud_cover"),
            "s2:processing_baseline": item.properties.get("s2:processing_baseline"),
            "source_collection": item.collection_id,
            "bands": ["B02", "B03", "B04", "B08", "B11", "B12"],
            "ndvi:mean": stats["ndvi_mean"],
            "ndvi:valid_ratio_pct": stats["valid_ratio_pct"],
            "cog:size_bytes": stats["cog_size_bytes"],
            "processing:elapsed_seconds": stats["elapsed_seconds"],
        },
        "assets": {
            "multiband": {
                "href": s3_uri,
                "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                "title": "Sentinel-2 Multi-Band COG (B02,B03,B04,B08,B11,B12)",
                "roles": ["data"],
                "eo:bands": [
                    {"name": "B02", "common_name": "blue"},
                    {"name": "B03", "common_name": "green"},
                    {"name": "B04", "common_name": "red"},
                    {"name": "B08", "common_name": "nir"},
                    {"name": "B11", "common_name": "swir16"},
                    {"name": "B12", "common_name": "swir22"},
                ],
            }
        },
        "links": [],
    }

    status, body = _http_json("POST", f"{base}/collections/{collection_id}/items", stac_item)
    if status == 409:
        status, body = _http_json("PUT", f"{base}/collections/{collection_id}/items/{item.id}", stac_item)
    if status not in (200, 201):
        raise RuntimeError(f"Gagal publish STAC Item '{item.id}': HTTP {status} - {body}")

    return f"{base}/collections/{collection_id}/items/{item.id}"


def main():
    parser = argparse.ArgumentParser(description="Stream Sentinel-2 L2A 6-Band COG tanpa GEE -> MinIO + pgSTAC")
    parser.add_argument("--bbox", default=os.getenv("DEFAULT_BBOX", "113.85,-2.25,113.95,-2.15"))
    parser.add_argument("--start", default=os.getenv("DEFAULT_START_DATE", "2025-01-01"))
    parser.add_argument("--end", default=os.getenv("DEFAULT_END_DATE", "2025-12-31"))
    parser.add_argument("--cloud", type=float, default=float(os.getenv("DEFAULT_MAX_CLOUD", "30")))
    parser.add_argument("--limit", type=int, default=1, help="Jumlah scene terbaik yang diproses")
    parser.add_argument("--out-dir", default="/data/output", help="Direktori output lokal COG")
    parser.add_argument("--dry-run", action="store_true", help="Hanya simpan lokal, skip upload MinIO & pgSTAC")
    args = parser.parse_args()

    bbox = parse_bbox(args.bbox)
    stac_url = os.getenv("STAC_API_URL", "https://earth-search.aws.element84.com/v1")

    print("=== STAC Query (Multi-Band B02,B03,B04,B08,B11,B12) ===")
    print(f"API   : {stac_url}")
    print(f"BBOX  : {bbox}")
    print(f"Range : {args.start} s/d {args.end} (max cloud {args.cloud}%)")

    catalog = Client.open(stac_url)
    search = catalog.search(
        collections=["sentinel-2-l2a"],
        bbox=bbox,
        datetime=f"{args.start}/{args.end}",
        query={"eo:cloud_cover": {"lt": args.cloud}},
        max_items=20,
    )
    items = list(search.items())
    if not items:
        print("Tidak ada scene Sentinel-2 yang cocok. Coba perluas rentang tanggal atau naikkan --cloud.")
        return

    items.sort(key=lambda i: i.properties.get("eo:cloud_cover", 100.0))
    selected = items[: args.limit]
    print(f"Ditemukan {len(items)} scene, memproses {len(selected)} scene terbaik.\n")

    titiler_port = os.getenv("TITILER_PORT", "8000")
    stac_api_port = os.getenv("STAC_API_PORT", "8080")
    local_stac_url = os.getenv("LOCAL_STAC_API_URL", f"http://localhost:{stac_api_port}")
    local_stac_col = os.getenv("LOCAL_STAC_COLLECTION", "sentinel-2-ndvi")

    if not args.dry_run:
        ensure_stac_collection(local_stac_url, local_stac_col)

    for item in selected:
        print(f"--- Scene: {item.id} | Tanggal: {item.datetime.date()} | Cloud: {item.properties.get('eo:cloud_cover'):.1f}% ---")
        out_path = Path(args.out_dir) / f"{item.id}_multiband.tif"
        stats = build_multiband_cog(item, bbox, out_path)

        size_mb = stats["cog_size_bytes"] / (1024 * 1024)
        print(
            f"  Selesai dalam {stats['elapsed_seconds']}s | "
            f"Ukuran 6-Band COG: {size_mb:.2f} MB | "
            f"Valid pixel: {stats['valid_ratio_pct']}% | "
            f"NDVI mean: {stats['ndvi_mean']}"
        )

        if args.dry_run:
            print(f"  [dry-run] Disimpan lokal di: {out_path}\n")
            continue

        object_key = f"multiband/{item.id}_multiband.tif"
        s3_uri = upload_to_minio(out_path, object_key)
        register_in_postgis(item, bbox, s3_uri, stats)
        publish_stac_item(local_stac_url, local_stac_col, item, bbox, s3_uri, stats)

        print(f"  MinIO    : {s3_uri}")
        print(f"  STAC Item: http://localhost:{stac_api_port}/collections/{local_stac_col}/items/{item.id}")
        print(
            f"  RGB Map  : http://localhost:{titiler_port}/collections/{local_stac_col}/items/{item.id}"
            f"/WebMercatorQuad/map.html?assets=multiband&expression=b3;b2;b1&rescale=0,2500\n"
        )

    print("Selesai! Buka WebGIS di http://localhost:8088 untuk switch RGB / SWIR / NDVI / NDMI.")


if __name__ == "__main__":
    main()
