# Deforest Stack (Podman — pgSTAC + STAC FastAPI + TiTiler-PgSTAC + MinIO + Martin)

Starter stack ringan & modern **tanpa GEE, tanpa GCS, dan tanpa GeoServer** untuk memproses, mengkatalogkan, dan menyajikan data **Sentinel-2 L2A** dari **2021–realtime**.

## Arsitektur

```text
AWS Earth Search (STAC + COG Sentinel-2 L2A)
                │  HTTP Range Request (hanya AOI + band B04, B08, SCL)
                ▼
         worker (Python + pip)
           ├── Hitung NDVI + Cloud Mask (SCL)
           ├── Simpan Cloud-Optimized GeoTIFF (COG)
           ├──► MinIO (S3 lokal: s3://deforest-cogs)
           ├──► PostGIS (tabel AOI, metadata, alert)  ──► Martin (:3000)
           └──► STAC FastAPI (:8080) ──► pgSTAC (:5432) ──► TiTiler-PgSTAC (:8000)
```

| Service | Port | Fungsi |
| :--- | :--- | :--- |
| `pgstac` (`deforest-postgis`) | `5432` | PostgreSQL + PostGIS + schema `pgstac` untuk jutaan STAC Item & alert spasial |
| `minio` (`cgr.dev/chainguard/minio`) | `9000` (API), `9001` (Console) | Object storage S3-compatible pengganti GCS |
| `stac-api` (`stac-fastapi-pgstac`) | `8080` | REST API standar STAC (`/collections`, `/search`, `/items`) |
| `titiler-pgstac` | `8000` | Dynamic raster tile & mosaic server langsung membaca `pgSTAC` + MinIO |
| `martin` | `3000` | Vector tile server (Rust, pengganti GeoServer) membaca tabel PostGIS |
| `worker` | *(on-demand)* | Container Python (`pip`) untuk stream COG, upload MinIO, & publish STAC Item |

---

## Cara Menjalankan (Podman di Windows)

> Menggunakan [run.ps1](file:///c:/Users/nadia/Documents/denny/deforest/run.ps1) (native `podman` CLI, **tidak perlu** `docker-compose` / `podman-compose`).

### 1. Nyalakan Podman Machine (jika belum aktif)
```powershell
podman machine start
```

### 2. Jalankan Infra Stack
```powershell
cd c:\Users\nadia\Documents\denny\deforest
.\run.ps1 up
```

### 3. Build & Jalankan Sample Download Sentinel-2 → MinIO + pgSTAC
```powershell
.\run.ps1 worker
```

Contoh custom AOI / rentang tanggal / jumlah scene:
```powershell
.\run.ps1 worker --bbox 101.40,0.40,101.55,0.55 --start 2025-01-01 --end 2025-06-30 --cloud 30 --limit 2
```

Mode dry-run (hanya simpan COG ke `./output`, skip MinIO/PostGIS/STAC API):
```powershell
.\run.ps1 worker --dry-run
```

Perintah bantu lainnya:
- `.\run.ps1 status` — cek status semua container
- `.\run.ps1 logs deforest-stac-api` — lihat log container
- `.\run.ps1 build-worker` — rebuild image worker setelah ubah `requirements.txt`
- `.\run.ps1 down` — hentikan & hapus container (volume data tetap aman)

---

## Cek Hasil & Endpoint

- **MinIO Console**: http://localhost:9001 (`minioadmin` / `minioadmin123`)
- **STAC FastAPI Docs**: http://localhost:8080/docs
- **STAC Collection Lokal**: http://localhost:8080/collections/sentinel-2-ndvi/items
- **TiTiler-PgSTAC Docs**: http://localhost:8000/docs
  (URL map viewer untuk item yang baru diproses otomatis dicetak di terminal oleh `worker`.)
- **Martin Vector Tile Catalog**: http://localhost:3000/catalog

---

## Kenapa Arsitektur Ini Siap untuk 2021–Realtime?
1. **Tidak download 1 scene penuh (±500 MB–1 GB):** `worker` hanya membaca byte *window* AOI untuk band `red`, `nir`, dan `scl`.
2. **STAC catalog lokal berstandar industri (`pgSTAC`):** Bisa menampung jutaan scene 2021–sekarang dengan query spasial/temporal dalam milidetik.
3. **Dynamic Mosaic (`titiler-pgstac`):** Tidak perlu menggabungkan ratusan file GeoTIFF secara manual — cukup query STAC berdasarkan tanggal/AOI/cloud cover.
4. **Ringan & bebas vendor lock-in:** Tanpa GEE, tanpa GCS, tanpa GeoServer (JVM).
