"""Konfigurasi dan fungsi bersama untuk semua tahap pipeline."""
import os
import re
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

ROOT = Path(os.environ.get("PADI_ROOT", Path(__file__).resolve().parents[1]))
DATA = ROOT / "data"
RAW = DATA / "raw"
REF = DATA / "ref"
BPS_DIR = REF / "bps"          # unduhan asli dari BPS
BRONZE = DATA / "bronze"
SILVER = DATA / "silver"
GOLD = DATA / "gold"
HASIL = ROOT / "hasil"
for _d in (RAW, REF, BPS_DIR, HASIL):
    _d.mkdir(parents=True, exist_ok=True)

TAHUN = [int(t) for t in os.environ.get("PADI_TAHUN", "2019,2020,2021,2022,2023,2024,2025").split(",")]

KOLOM = ["ID", "DATE", "ELEMENT", "DATA_VALUE", "M_FLAG", "Q_FLAG", "S_FLAG", "OBS_TIME"]
SKEMA = StructType([
    StructField(k, IntegerType() if k == "DATA_VALUE" else StringType(), True) for k in KOLOM
])


def buat_spark(nama="ETL-Padi"):
    spark = (SparkSession.builder.appName(nama)
             .master("local[*]")
             .config("spark.driver.memory", os.environ.get("PADI_DRIVER_MEM", "8g"))
             .config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def file_raw():
    files = [RAW / f"{t}.csv" for t in TAHUN]
    hilang = [str(f) for f in files if not f.exists()]
    if hilang:
        raise SystemExit("File mentah belum ada, jalankan 01_ingestion_eda.py dulu:\n" + "\n".join(hilang))
    return [str(f) for f in files]


def ukuran_mb(path):
    path = Path(path)
    if path.is_file():
        return path.stat().st_size / 1024 ** 2
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) / 1024 ** 2


# ---------- Nama provinsi (34 provinsi; pemekaran Papua digabung ke induk) ----------
_PROVINSI = {
    "Aceh": [], "Sumatera Utara": ["North Sumatra"], "Sumatera Barat": ["West Sumatra"],
    "Riau": [], "Jambi": [], "Sumatera Selatan": ["South Sumatra"], "Bengkulu": [], "Lampung": [],
    "Kepulauan Bangka Belitung": ["Kep. Bangka Belitung", "Bangka Belitung", "Bangka Belitung Islands"],
    "Kepulauan Riau": ["Kep. Riau", "Riau Islands"],
    "DKI Jakarta": ["Jakarta", "Jakarta Special Capital Region", "Special Capital Region of Jakarta"],
    "Jawa Barat": ["West Java"], "Jawa Tengah": ["Central Java"],
    "DI Yogyakarta": ["D.I. Yogyakarta", "Daerah Istimewa Yogyakarta", "Yogyakarta",
                      "Special Region of Yogyakarta", "Yogyakarta Special Region"],
    "Jawa Timur": ["East Java"], "Banten": [], "Bali": [],
    "Nusa Tenggara Barat": ["West Nusa Tenggara"], "Nusa Tenggara Timur": ["East Nusa Tenggara"],
    "Kalimantan Barat": ["West Kalimantan"], "Kalimantan Tengah": ["Central Kalimantan"],
    "Kalimantan Selatan": ["South Kalimantan"], "Kalimantan Timur": ["East Kalimantan"],
    "Kalimantan Utara": ["North Kalimantan"], "Sulawesi Utara": ["North Sulawesi"],
    "Sulawesi Tengah": ["Central Sulawesi"], "Sulawesi Selatan": ["South Sulawesi"],
    "Sulawesi Tenggara": ["Southeast Sulawesi"], "Gorontalo": [], "Sulawesi Barat": ["West Sulawesi"],
    "Maluku": [], "Maluku Utara": ["North Maluku"],
    "Papua Barat": ["West Papua", "Papua Barat Daya"],
    "Papua": ["Papua Selatan", "Papua Tengah", "Papua Pegunungan"],
}


def _kunci(teks):
    return re.sub(r"[^a-z]", "", str(teks).lower())


_ALIAS = {_kunci(a): utama for utama, lain in _PROVINSI.items() for a in [utama, *lain]}


def nama_provinsi(teks):
    """Nama provinsi baku, atau None bila bukan nama provinsi."""
    return _ALIAS.get(_kunci(teks))
