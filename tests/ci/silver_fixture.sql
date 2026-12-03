-- Data contoh untuk menguji layer gold (dbt build) di CI tanpa menjalankan Airflow/Spark.
-- Dijalankan setelah sql/warehouse/silver.sql dan `dbt seed` (butuh tabel referensi.aset).
--   psql -v ON_ERROR_STOP=1 -f tests/ci/silver_fixture.sql

-- Kab/kota diambil dari seed aset: centroid = rata-rata koordinat aset di kab/kota itu
INSERT INTO silver.kabkota (kode_kabkota, nama_kabkota, jenis, kode_provinsi, nama_provinsi, lat, lon, luas_km2, penduduk)
SELECT
    kode_kabkota,
    max(nama_kabkota),
    CASE WHEN max(nama_kabkota) LIKE 'Kota %' THEN 'kota' ELSE 'kabupaten' END,
    max(kode_provinsi),
    max(nama_provinsi),
    avg(lat),
    avg(lon),
    1000,
    100000
FROM referensi.aset
GROUP BY kode_kabkota
ON CONFLICT (kode_kabkota) DO NOTHING;

-- Dua gempa M6 tepat di lokasi aset pertama dan kedua (pasti menghasilkan paparan),
-- satu dari tiap sumber, plus satu gempa kecil yang tidak boleh menghasilkan paparan
INSERT INTO silver.gempa (sumber, sumber_event_id, waktu_utc, lat, lon, kedalaman_km, magnitudo, keterangan_lokasi,
                          diperbarui_utc, kode_kabkota, jarak_kabkota_km)
SELECT 'usgs', 'ci-usgs-1', now() - interval '10 days', lat, lon, 10, 6.0, 'fixture CI', now(), kode_kabkota, 0
FROM referensi.aset ORDER BY aset_id LIMIT 1
ON CONFLICT DO NOTHING;

INSERT INTO silver.gempa (sumber, sumber_event_id, waktu_utc, lat, lon, kedalaman_km, magnitudo, keterangan_lokasi,
                          diperbarui_utc, kode_kabkota, jarak_kabkota_km)
SELECT 'bmkg', 'ci-bmkg-1', now() - interval '5 days', lat, lon, 15, 6.2, 'fixture CI', now(), kode_kabkota, 0
FROM referensi.aset ORDER BY aset_id OFFSET 1 LIMIT 1
ON CONFLICT DO NOTHING;

INSERT INTO silver.gempa (sumber, sumber_event_id, waktu_utc, lat, lon, kedalaman_km, magnitudo, keterangan_lokasi,
                          diperbarui_utc, kode_kabkota, jarak_kabkota_km)
SELECT 'usgs', 'ci-usgs-kecil', now() - interval '3 days', lat, lon, 10, 3.5, 'fixture CI', now(), kode_kabkota, 0
FROM referensi.aset ORDER BY aset_id OFFSET 2 LIMIT 1
ON CONFLICT DO NOTHING;
