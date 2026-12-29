"""Tahap 3: Pandas vs PySpark, CSV vs Parquet, uji partisi dan cache.

Tiap ukuran Pandas dijalankan di proses terpisah, sehingga kehabisan memori
tercatat sebagai hasil dan tidak menghentikan skrip.
"""
import contextlib
import csv
import statistics
import subprocess
import sys
import time

from pyspark.sql import functions as F

from common import BRONZE, HASIL, SKEMA, TAHUN, buat_spark, file_raw, ukuran_mb

ULANG = 3


def ukur(fn, ulang=ULANG):
    waktu = []
    for _ in range(ulang):
        t = time.perf_counter()
        fn()
        waktu.append(time.perf_counter() - t)
    return statistics.median(waktu)


def pandas_worker(n):
    import pandas as pd
    files = file_raw()[:n]

    def tugas():
        df = pd.concat(pd.read_csv(f, header=None, names=SKEMA.fieldNames(), usecols=["ID", "ELEMENT", "DATA_VALUE"]) for f in files)
        df[df.ID.str.startswith("ID")].groupby(["ID", "ELEMENT"]).DATA_VALUE.mean()

    print("WAKTU", ukur(tugas))


def uji_pandas(n):
    p = subprocess.run([sys.executable, __file__, "--pandas-worker", str(n)], capture_output=True, text=True)
    for baris in p.stdout.splitlines():
        if baris.startswith("WAKTU"):
            return float(baris.split()[1]), "OK"
    if p.returncode in (-9, 137) or "MemoryError" in p.stderr:
        return None, "GAGAL: kehabisan memori"
    return None, f"GAGAL (kode {p.returncode}): {p.stderr.strip()[-200:]}"


def main():
    files = file_raw()
    if not BRONZE.exists():
        raise SystemExit("Bronze belum ada, jalankan 01_ingestion_eda.py dulu.")
    ukuran = sorted({n for n in (1, 3, 7) if n <= len(files)} | {len(files)})
    hasil = []  # skenario, data, detik, ukuran_mb, status

    def catat(skenario, n, detik, mb, status="OK"):
        hasil.append((skenario, f"{n} tahun", None if detik is None else round(detik, 3), round(mb, 1), status))
        print(f"{skenario:38s} {n} tahun  {detik if detik is None else round(detik, 2)}  {status}")

    mb_csv = {n: sum(ukuran_mb(f) for f in files[:n]) for n in ukuran}

    # Pandas lebih dulu, sebelum Spark memakai memori
    for n in ukuran:
        detik, status = uji_pandas(n)
        catat("Pandas, CSV", n, detik, mb_csv[n], status)

    spark = buat_spark("03-benchmark")

    def agregasi_rata(daftar):
        (spark.read.csv(daftar, header=False, schema=SKEMA)
         .filter(F.col("ID").startswith("ID"))
         .groupBy("ID", "ELEMENT").agg(F.avg("DATA_VALUE")).collect())

    spark.catalog.clearCache()
    for n in ukuran:
        catat("PySpark, CSV", n, ukur(lambda: agregasi_rata(files[:n])), mb_csv[n])

    # CSV vs Parquet: kueri identik
    def kueri(df):
        return (df.filter(F.col("ID").startswith("ID")).filter(F.col("ELEMENT") == "PRCP")
                .groupBy("ID").agg(F.avg("DATA_VALUE")))

    baca_csv = lambda: spark.read.csv(files, header=False, schema=SKEMA)
    baca_parquet = lambda: spark.read.parquet(str(BRONZE))
    catat("Kueri PRCP: CSV", len(files), ukur(lambda: kueri(baca_csv()).collect()), mb_csv[len(files)])
    catat("Kueri PRCP: Parquet", len(files), ukur(lambda: kueri(baca_parquet()).collect()), ukuran_mb(BRONZE))

    # Partition pruning: saring satu tahun pada kolom partisi
    satu = TAHUN[-1]
    catat(f"Parquet, partition pruning YEAR={satu}", 1,
          ukur(lambda: kueri(baca_parquet().filter(F.col("YEAR") == satu)).collect()),
          ukuran_mb(BRONZE / f"YEAR={satu}"))

    with open(HASIL / "explain_csv_parquet.txt", "w") as f, contextlib.redirect_stdout(f):
        print("=== CSV ===")
        kueri(baca_csv()).explain(True)
        print("=== PARQUET ===")
        kueri(baca_parquet()).explain(True)
        print("=== PARQUET + PARTITION PRUNING ===")
        kueri(baca_parquet().filter(F.col("YEAR") == satu)).explain(True)

    # Jumlah partisi shuffle (AQE dimatikan agar tidak digabung otomatis)
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    for p in [8, 16, 64, 200]:
        spark.conf.set("spark.sql.shuffle.partitions", str(p))
        catat(f"shuffle.partitions={p}", len(files), ukur(lambda: kueri(baca_parquet()).collect()), ukuran_mb(BRONZE))

    # Dengan dan tanpa cache
    spark.conf.set("spark.sql.shuffle.partitions", "16")
    spark.catalog.clearCache()
    dasar = baca_parquet().filter(F.col("ID").startswith("ID"))
    catat("Tanpa cache", len(files), ukur(lambda: kueri(dasar).collect()), ukuran_mb(BRONZE))
    dasar.cache()
    dasar.count()  # isi cache dulu, di luar pengukuran
    catat("Dengan cache()", len(files), ukur(lambda: kueri(dasar).collect()), ukuran_mb(BRONZE))
    dasar.unpersist()

    with open(HASIL / "benchmark.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["skenario", "data", "waktu_median_detik", "ukuran_disk_mb", "status"])
        w.writerows(hasil)
    print("Tersimpan:", HASIL / "benchmark.csv")
    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--pandas-worker":
        pandas_worker(int(sys.argv[2]))
    else:
        main()
