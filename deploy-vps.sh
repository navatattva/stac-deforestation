#!/usr/bin/env bash
set -euo pipefail

# Deploy Deforest Stack di VPS Ubuntu/Debian (4 vCPU / 8 GB RAM / 100 GB NVMe)
# Menggunakan Podman + podman-compose (tanpa GEE, tanpa GCS, tanpa GeoServer).

echo "=== [1/4] Setup Swap 4 GB (pengaman RAM 8 GB) ==="
if [ ! -f /swapfile ] && [ "$(swapon --show | wc -l)" -eq 0 ]; then
  sudo fallocate -l 4G /swapfile
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile
  sudo swapon /swapfile
  echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
  echo "  Swap 4 GB aktif."
else
  echo "  Swap sudah ada, dilewati."
fi

echo "=== [2/4] Install Podman & podman-compose ==="
if ! command -v podman >/dev/null 2>&1 || ! command -v podman-compose >/dev/null 2>&1; then
  sudo apt-get update -y
  sudo apt-get install -y podman podman-compose curl
else
  echo "  Podman & podman-compose sudah terpasang."
fi

echo "=== [3/4] Siapkan .env & folder output ==="
if [ ! -f .env ]; then
  cp .env.example .env
  echo "  .env dibuat dari .env.example."
  echo "  PENTING: Segera ganti POSTGRES_PASSWORD dan MINIO_ROOT_PASSWORD di .env untuk produksi!"
fi
mkdir -p output/jobs
mkdir -p jobs

echo "=== [4/4] Build & jalankan stack ==="
podman-compose up -d --build

echo ""
echo "=== Status Container ==="
podman ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

echo ""
echo "Selesai! Akses layanan (ganti <IP_VPS> dengan IP publik server):"
echo "  WebGIS MapLibre  : http://<IP_VPS>:8088"
echo "  Composite API    : http://<IP_VPS>:8090/docs"
echo "  STAC FastAPI     : http://<IP_VPS>:8080/docs"
echo "  TiTiler-PgSTAC   : http://<IP_VPS>:8000/docs"
echo "  MinIO Console    : http://<IP_VPS>:9001"
echo "  Martin Catalog   : http://<IP_VPS>:3000/catalog"
echo ""
echo "Catatan keamanan: Buka hanya port 80/443 (via Caddy/Nginx HTTPS) atau 8088 di firewall."
if ! grep -qE '^API_KEY=.+' .env 2>/dev/null; then
  echo "PERINGATAN: API_KEY di .env masih kosong, sehingga API job terbuka untuk publik."
  echo "           Isi API_KEY lalu jalankan ulang deploy; WebGIS akan meminta key tersebut."
fi
if ! grep -qE '^PUBLIC_WEB_URL=.+' .env 2>/dev/null; then
  echo "PERINGATAN: Isi PUBLIC_WEB_URL=http://<IP_VPS>:8088 di .env agar tautan unduh pada STAC Item mengarah ke server ini."
fi
