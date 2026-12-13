# Deforest Stack (Podman — pgSTAC + STAC FastAPI + TiTiler-PgSTAC + MinIO + Martin)

Starter stack ringan & modern **tanpa GEE, tanpa GCS, dan tanpa GeoServer** untuk memproses, mengkatalogkan, dan menyajikan data **Sentinel-2 L2A** dari **2021–realtime**.

## Arsitektur

```text
AWS Earth Search (STAC + COG Sentinel-2 L2A, koleksi sentinel-2-c1-l2a)
                 │  HTTP Range Request (hanya window AOI; paralel IO_WORKERS thread)
                 ▼
          worker (Python + pip)
            ├── Semua band rapat ke satu grid 10 m (WarpedVRT)
            ├── Cloud mask SCL + cloud probability (satu aturan untuk T0 & T1)
            ├── Composite nanmedian per strip (memori dibatasi STRIP_MEM_MB)
            ├── Simpan Cloud-Optimized GeoTIFF (COG)
            ├──► MinIO (S3 lokal: s3://deforest-cogs)
            ├──► PostGIS (tabel scene, alert)  ──► Martin (:3000)
            └──► STAC FastAPI (:8080) ──► pgSTAC (:5432) ──► TiTiler-PgSTAC (:8000)

          web (nginx, :8088) ──► WebGIS MapLibre + proxy /stac /titiler /martin /api /exports
```

| Service | Port | Fungsi |
| :--- | :--- | :--- |
| `pgstac` (`deforest-postgis`) | `5432` | PostgreSQL + PostGIS + schema `pgstac` untuk jutaan STAC Item & alert spasial |
| `minio` (`cgr.dev/chainguard/minio`) | `9000` (API), `9001` (Console) | Object storage S3-compatible pengganti GCS |
| `stac-api` (`stac-fastapi-pgstac`) | `8080` | REST API standar STAC (`/collections`, `/search`, `/items`) |
| `titiler-pgstac` | `8000` | Dynamic raster tile & mosaic server langsung membaca `pgSTAC` + MinIO |
| `martin` | `3000` | Vector tile server (Rust, pengganti GeoServer) membaca tabel PostGIS |
| `api` | `8090` | Composite Generator: job async T0/T1 (bisa dipilih dari WebGIS) |
| `web` | `8088` | WebGIS MapLibre + proxy nginx (`/stac`, `/titiler`, `/martin`, `/api`, `/exports`) |
| `worker` | *(on-demand)* | Container Python (`pip`) untuk CLI `worker` (satu scene) dan `detect` (alert) |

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

Deteksi deforestasi (composite indeks T0 vs T1 → poligon alert ke PostGIS, GeoJSON, dan STAC):
```powershell
.\run.ps1 detect --aoi-name kalimantan-sample --bbox 113.85,-2.25,113.95,-2.15
```

Perintah bantu lainnya:
- `.\run.ps1 status` — cek status semua container
- `.\run.ps1 logs deforest-stac-api` — lihat log container
- `.\run.ps1 build-worker` — rebuild image worker setelah ubah `requirements.txt`/`Dockerfile`
- `.\run.ps1 down` — hentikan & hapus container (volume data tetap aman)

### 4. WebGIS & Composite API
Buka **http://localhost:8088**. Tab *Generate T0/T1* mengirim job ke Composite API (`http://localhost:8090/docs`); pilih koleksi pada dropdown *Koleksi STAC* untuk menampilkan scene, composite, atau delta/alert di peta.

---

## Sumber data, cloud mask, dan paralelisme

- **Sumber:** STAC API AWS Earth Search, koleksi `sentinel-2-c1-l2a` (L2A reprocessed ESA Collection-1). Semua asset berupa COG publik dan tiap scene memiliki layer cloud probability — padanan `COPERNICUS/S2_CLOUD_PROBABILITY` di GEE. Reflektansi memakai `scale`/`offset` per asset (`raster:bands`), setara `S2_SR_HARMONIZED`.
- **Grid:** band 10 m dan 20 m dibaca dengan `WarpedVRT` sehingga tepat berada pada satu grid 10 m (tanpa pergeseran setengah piksel, tanpa campuran nodata di tepi).
- **Cloud mask:** `scl_cloud_prob` (SCL + cloud probability), `scl_only`, atau `s2cloudless` (lokal, eksperimental). Satu aturan dipakai untuk semua scene T0 dan T1; bila mode yang diminta tidak tersedia, job turun mode dan mencatatnya pada *warnings*.
- **Pemilihan scene:** diurutkan di server berdasarkan cloud cover, lalu dipilih berdasarkan piksel valid di atas AOI (bukan cloud cover satu tile). Duplikat satu akuisisi dibuang.
- **Paralelisme:** `IO_WORKERS` thread (default 4) membaca COG remote secara bersamaan. Hasil identik bit demi bit berapa pun jumlah thread; CPU tetap rendah karena pekerjaan didominasi tunggu jaringan. Memori dibatasi per strip (`STRIP_MEM_MB`, default 512 MB) sehingga tidak bergantung pada luas AOI, dan AOI dibatasi `MAX_AOI_PIXELS`.
- **Kegagalan jaringan:** baca yang gagal diulang dengan batas waktu (`GDAL_HTTP_TIMEOUT`, `IO_RETRY_DEADLINE`), lalu job gagal dengan pesan yang jelas alih-alih menggantung.

---

## Cek Hasil & Endpoint

- **WebGIS**: http://localhost:8088
- **Composite API Docs**: http://localhost:8090/docs
- **MinIO Console**: http://localhost:9001 (`minioadmin` / `minioadmin123`)
- **STAC FastAPI Docs**: http://localhost:8080/docs
- **Koleksi STAC lokal**:
  - `sentinel-2-ndvi` — COG satu scene: http://localhost:8080/collections/sentinel-2-ndvi/items
  - `sentinel-2-composites` — composite T0/T1: http://localhost:8080/collections/sentinel-2-composites/items
  - `deforestation-delta` — delta NDVI/NBR + alert: http://localhost:8080/collections/deforestation-delta/items
- **TiTiler-PgSTAC Docs**: http://localhost:8000/docs
- **Martin Vector Tile Catalog**: http://localhost:3000/catalog

Setiap STAC Item menyimpan `proj:*`, `eo:bands`, `raster:bands`, rentang waktu (`start_datetime`/`end_datetime`), ringkasan pemrosesan (`processing:lineage`) beserta provenance terstruktur (`deforest:provenance`: parameter, scene, statistik), serta `alternate` href yang bisa diunduh dari `PUBLIC_WEB_URL` (`/exports/...`). Isi `API_KEY` di `.env` untuk membatasi akses API.

---

## Kenapa Arsitektur Ini Siap untuk 2021–Realtime?
1. **Tidak download 1 scene penuh (±500 MB–1 GB):** `worker` hanya membaca byte *window* AOI untuk band yang dibutuhkan.
2. **STAC catalog lokal berstandar industri (`pgSTAC`):** Bisa menampung jutaan scene 2021–sekarang dengan query spasial/temporal dalam milidetik.
3. **Dynamic Mosaic (`titiler-pgstac`):** Tidak perlu menggabungkan ratusan file GeoTIFF secara manual — cukup query STAC berdasarkan tanggal/AOI/cloud cover.
4. **Ringan & bebas vendor lock-in:** Tanpa GEE, tanpa GCS, tanpa GeoServer (JVM).
5. **Katalog sumber konsisten:** satu baseline pemrosesan (Collection-1) untuk seluruh arsip, tanpa duplikat akuisisi.
