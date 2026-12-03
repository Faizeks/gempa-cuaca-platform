"""Demo dataset untuk presentasi: menampilkan isi kelima sumber data langsung di terminal.

Jalankan dari folder proyek (Git Bash / terminal VS Code), saat Docker sedang berjalan:

    docker compose exec -T airflow-scheduler python -u scripts/demo_dataset.py --jeda

Pilihan:
    --jeda          tunggu Enter di antara bagian (enak untuk presentasi)
    --bagian N      hanya tampilkan bagian N (0-5)

Bagian:
    0  Data lake bronze: file mentah per sumber
    1  BMKG Gempa: gempa terbaru langsung dari API BMKG + jumlah di warehouse
    2  BMKG Prakiraan Cuaca: contoh prakiraan per 3 jam
    3  USGS: histori gempa sejak 2015 dan gempa terkuat
    4  Kode wilayah Kemendagri: kab/kota, luas, penduduk
    5  Aset sintetis: portofolio gudang dan polis
"""

from __future__ import annotations

import argparse
import csv
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from pipeline import config  # noqa: E402

ASET_CSV = ROOT / "dbt" / "seeds" / "aset.csv"
WIDTH = 78


# ---------------------------------------------------------------- tampilan
def judul(nomor: int, teks: str) -> None:
    print()
    print("=" * WIDTH)
    print(f" {nomor}. {teks}")
    print("=" * WIDTH)


def info(label: str, nilai: object) -> None:
    print(f"  {label:<28} {nilai}")


def tabel(header: list[str], rows: list[tuple], lebar_maks: int = 38) -> None:
    def teks(v: object) -> str:
        if v is None:
            return "-"
        s = _id(f"{v:,.1f}") if isinstance(v, float) else str(v)
        return s if len(s) <= lebar_maks else s[: lebar_maks - 1] + "…"

    data = [[teks(v) for v in row] for row in rows]
    widths = [max(len(h), *(len(r[i]) for r in data)) if data else len(h) for i, h in enumerate(header)]
    garis = "  " + "-+-".join("-" * w for w in widths)
    print("  " + " | ".join(h.ljust(w) for h, w in zip(header, widths, strict=True)))
    print(garis)
    for r in data:
        print("  " + " | ".join(c.ljust(w) for c, w in zip(r, widths, strict=True)))


def _id(s: str) -> str:
    """Format angka gaya Indonesia: titik untuk ribuan, koma untuk desimal."""
    return s.replace(",", "#").replace(".", ",").replace("#", ".")


def rupiah(nilai: float) -> str:
    if nilai >= 1e12:
        return _id(f"Rp{nilai / 1e12:,.2f} triliun")
    return _id(f"Rp{nilai / 1e9:,.1f} miliar")


def angka(n: int) -> str:
    return f"{n:,}".replace(",", ".")


# ---------------------------------------------------------------- koneksi
def query(conn, sql: str, params: tuple = ()) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def buka_warehouse():
    try:
        from pipeline.load.warehouse import connect

        conn = connect()
        conn.execute("SET TIME ZONE 'UTC'")
        return conn
    except Exception as exc:  # demo tetap jalan tanpa warehouse
        print(f"  (warehouse tidak bisa dihubungi: {exc.__class__.__name__}; bagian 1-4 dilewati)")
        return None


# ---------------------------------------------------------------- bagian
def bagian_bronze(_conn) -> None:
    judul(0, "Data lake bronze: file mentah dari setiap sumber")
    print(f"  Lokasi: {config.BRONZE_DIR}  (di laptop: folder data/bronze)")
    print()
    rows = []
    if config.BRONZE_DIR.exists():
        for sumber in sorted(p for p in config.BRONZE_DIR.iterdir() if p.is_dir()):
            files = [f for f in sumber.rglob("*") if f.is_file() and not f.name.startswith(".")]
            ukuran = sum(f.stat().st_size for f in files) / 1e6
            contoh = files[-1].relative_to(config.BRONZE_DIR) if files else "-"
            rows.append((sumber.name, angka(len(files)), _id(f"{ukuran:,.1f} MB"), str(contoh)))
    tabel(["Sumber", "File", "Ukuran", "Contoh path (partisi gaya Hive)"], rows, lebar_maks=60)


def bagian_bmkg_gempa(conn) -> None:
    judul(1, "BMKG Gempa: gempa terbaru, langsung dari API BMKG")
    url = config.BMKG_GEMPA_BASE_URL + "autogempa.json"
    print(f"  GET {url}")
    print()
    try:
        from pipeline.extract import bmkg_gempa
        from pipeline.http import build_session

        event = bmkg_gempa.extract_events(bmkg_gempa.fetch_feed(build_session(total_retries=1), "autogempa"))[0]
        for key in ("Tanggal", "Jam", "Magnitude", "Kedalaman", "Coordinates", "Wilayah", "Potensi", "Dirasakan"):
            if event.get(key):
                info(key, event[key])
    except Exception as exc:
        print(f"  (API tidak terjangkau: {exc.__class__.__name__}; lanjut dengan data yang sudah tersimpan)")
    if conn is None:
        return
    print()
    n, awal, akhir = query(
        conn, "SELECT count(*), min(waktu_utc)::date, max(waktu_utc)::date FROM silver.gempa WHERE sumber = 'bmkg'"
    )[0]
    info("Gempa BMKG di warehouse", f"{angka(n)} kejadian ({awal} s.d. {akhir})")
    rows = query(
        conn,
        """SELECT feed_bmkg, count(*) FROM silver.gempa WHERE sumber = 'bmkg'
           GROUP BY 1 ORDER BY 2 DESC""",
    )
    for feed, jumlah in rows:
        info(f"  feed {feed}", angka(jumlah))


def bagian_bmkg_cuaca(conn) -> None:
    judul(2, "BMKG Prakiraan Cuaca: per 3 jam, 3 hari ke depan")
    if conn is None:
        return
    lokasi, analisis, awal, akhir = query(
        conn,
        """SELECT count(DISTINCT adm4), max(analisis_utc), min(tanggal_lokal), max(tanggal_lokal)
           FROM silver.prakiraan_cuaca""",
    )[0]
    info("Lokasi (desa/kelurahan)", angka(lokasi))
    info("Analisis BMKG terbaru (UTC)", f"{analisis:%Y-%m-%d %H:%M}" if analisis else "-")
    info("Rentang tanggal prakiraan", f"{awal} s.d. {akhir}")
    print()
    rows = query(
        conn,
        """WITH satu AS (
               SELECT adm4 FROM silver.prakiraan_cuaca
               WHERE analisis_utc = (SELECT max(analisis_utc) FROM silver.prakiraan_cuaca)
               ORDER BY adm4 LIMIT 1
           )
           SELECT p.tanggal_lokal, lpad(p.jam_lokal::text, 2, '0') || ':00', p.desa, p.cuaca,
                  p.suhu_c, p.kelembapan_pct, p.curah_hujan_mm
           FROM silver.prakiraan_cuaca p JOIN satu USING (adm4)
           WHERE p.analisis_utc = (SELECT max(analisis_utc) FROM silver.prakiraan_cuaca)
           ORDER BY p.waktu_utc LIMIT 8""",
    )
    tabel(["Tanggal", "Jam", "Desa", "Cuaca", "Suhu °C", "Lembap %", "Hujan mm"], rows)


def bagian_usgs(conn) -> None:
    judul(3, "USGS: katalog gempa M4+ wilayah Indonesia sejak 2015")
    if conn is None:
        return
    n, awal, akhir, m5 = query(
        conn,
        """SELECT count(*), min(waktu_utc)::date, max(waktu_utc)::date, count(*) FILTER (WHERE magnitudo >= 5)
           FROM silver.gempa WHERE sumber = 'usgs'""",
    )[0]
    info("Jumlah gempa", angka(n))
    info("Rentang waktu", f"{awal} s.d. {akhir}")
    info("Di antaranya M5+", angka(m5))
    print()
    print("  5 gempa terkuat dalam 12 bulan terakhir:")
    rows = query(
        conn,
        """SELECT waktu_utc::date, magnitudo, kedalaman_km, keterangan_lokasi
           FROM silver.gempa
           WHERE sumber = 'usgs' AND waktu_utc >= now() - interval '12 months'
           ORDER BY magnitudo DESC, waktu_utc DESC LIMIT 5""",
    )
    tabel(["Tanggal", "M", "Dalam km", "Lokasi"], rows, lebar_maks=44)


def bagian_wilayah(conn) -> None:
    judul(4, "Kode wilayah Kemendagri: kab/kota, centroid, luas, penduduk")
    if conn is None:
        return
    kabkota, provinsi, penduduk = query(
        conn, "SELECT count(*), count(DISTINCT kode_provinsi), sum(penduduk) FROM silver.kabkota"
    )[0]
    info("Kabupaten/kota", angka(kabkota))
    info("Provinsi", angka(provinsi))
    info("Total penduduk", angka(int(penduduk or 0)))
    print()
    print("  5 kab/kota dengan penduduk terbanyak:")
    rows = query(
        conn,
        """SELECT kode_kabkota, nama_kabkota, nama_provinsi, luas_km2, penduduk
           FROM silver.kabkota ORDER BY penduduk DESC NULLS LAST LIMIT 5""",
    )
    tabel(["Kode", "Kab/kota", "Provinsi", "Luas km²", "Penduduk"], [(*r[:4], angka(r[4] or 0)) for r in rows])


def bagian_aset(_conn) -> None:
    judul(5, "Aset sintetis: portofolio gudang logistik dan objek polis")
    print("  Sumber: dbt/seeds/aset.csv (dibuat scripts/generate_assets.py, seed tetap = bisa direproduksi)")
    print()
    with ASET_CSV.open(encoding="utf-8") as f:
        aset = list(csv.DictReader(f))
    total = sum(float(a["nilai_rp"]) for a in aset)
    info("Jumlah aset", angka(len(aset)))
    info("Total nilai", rupiah(total))
    info("Tersebar di", f"{len({a['kode_provinsi'] for a in aset})} provinsi")
    print()
    per_jenis = Counter(a["jenis"] for a in aset)
    nilai_jenis = Counter()
    for a in aset:
        nilai_jenis[a["jenis"]] += float(a["nilai_rp"])
    tabel(["Jenis", "Jumlah", "Nilai"], [(j, angka(per_jenis[j]), rupiah(nilai_jenis[j])) for j in sorted(per_jenis)])
    print()
    print("  Contoh 3 baris:")
    tabel(
        ["aset_id", "jenis", "kategori", "kab/kota", "nilai"],
        [(a["aset_id"], a["jenis"], a["kategori"], a["nama_kabkota"], rupiah(float(a["nilai_rp"]))) for a in aset[:3]],
    )


BAGIAN = [bagian_bronze, bagian_bmkg_gempa, bagian_bmkg_cuaca, bagian_usgs, bagian_wilayah, bagian_aset]


def main(argv: list[str] | None = None) -> int:
    """Entry point CLI: tampilkan ringkasan kelima sumber data, per bagian atau semuanya."""
    parser = argparse.ArgumentParser(description="Demo dataset Platform Data Risiko Bencana")
    parser.add_argument("--jeda", action="store_true", help="tunggu Enter di antara bagian")
    parser.add_argument("--bagian", type=int, choices=range(len(BAGIAN)), help="hanya tampilkan satu bagian")
    args = parser.parse_args(argv)

    pilihan = [BAGIAN[args.bagian]] if args.bagian is not None else BAGIAN
    perlu_db = any(f in pilihan for f in BAGIAN[1:5])
    conn = buka_warehouse() if perlu_db else None
    try:
        for i, fungsi in enumerate(pilihan):
            fungsi(conn)
            if args.jeda and i < len(pilihan) - 1:
                input("\n  [Enter] lanjut ...")
    finally:
        if conn is not None:
            conn.close()
    print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
