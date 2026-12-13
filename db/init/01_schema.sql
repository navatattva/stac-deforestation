CREATE EXTENSION IF NOT EXISTS postgis;

-- Area of Interest (misalnya konsesi, kebun, atau bounding box uji coba)
CREATE TABLE IF NOT EXISTS aoi_polygons (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    description TEXT,
    geom geometry(Polygon, 4326) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_aoi_polygons_geom
    ON aoi_polygons USING GIST (geom);

-- Metadata scene Sentinel yang sudah di-stream & disimpan sebagai COG ke MinIO
CREATE TABLE IF NOT EXISTS sentinel_scenes (
    id SERIAL PRIMARY KEY,
    item_id TEXT NOT NULL UNIQUE,
    collection TEXT NOT NULL,
    acquired_at TIMESTAMPTZ NOT NULL,
    cloud_cover DOUBLE PRECISION,
    ndvi_mean DOUBLE PRECISION,
    cog_s3_uri TEXT NOT NULL,
    cog_size_bytes BIGINT,
    elapsed_seconds DOUBLE PRECISION,
    geom geometry(Polygon, 4326) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sentinel_scenes_geom
    ON sentinel_scenes USING GIST (geom);

CREATE INDEX IF NOT EXISTS idx_sentinel_scenes_acquired_at
    ON sentinel_scenes (acquired_at DESC);

-- Tabel siap pakai untuk hasil alert deforestasi (incremental)
CREATE TABLE IF NOT EXISTS deforestation_alerts (
    id SERIAL PRIMARY KEY,
    aoi_name TEXT,
    source_item_id TEXT REFERENCES sentinel_scenes(item_id) ON DELETE SET NULL,
    detected_date DATE NOT NULL,
    ndvi_delta DOUBLE PRECISION,
    severity TEXT,
    area_ha DOUBLE PRECISION,
    nbr_delta DOUBLE PRECISION,
    ndmi_delta DOUBLE PRECISION,
    baseline_ndvi DOUBLE PRECISION,
    latest_ndvi DOUBLE PRECISION,
    geom geometry(Polygon, 4326) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_deforestation_alerts_geom
    ON deforestation_alerts USING GIST (geom);

CREATE INDEX IF NOT EXISTS idx_deforestation_alerts_date
    ON deforestation_alerts (detected_date DESC);

-- Seed satu contoh AOI di Riau (selaras dengan DEFAULT_BBOX)
INSERT INTO aoi_polygons (name, description, geom)
VALUES (
    'sample-riau-aoi',
    'Contoh bounding box monitoring Sentinel-2 (Riau)',
    ST_MakeEnvelope(101.40, 0.40, 101.55, 0.55, 4326)
)
ON CONFLICT (name) DO NOTHING;
