"""Tahap 1: unduh data, baca dengan skema eksplisit, EDA awal, simpan Bronze."""
import json
import urllib.request

from pyspark.sql import functions as F

from common import BRONZE, HASIL, RAW, REF, SKEMA, TAHUN, buat_spark, file_raw, ukuran_mb

S3 = "https://noaa-ghcn-pds.s3.amazonaws.com"
BATAS_API = "https://www.geoboundaries.org/api/current/gbOpen/IDN/ADM1/"


def unduh(tujuan, *urls):
    """Unduh ke file .part dulu supaya file setengah jadi tidak dianggap selesai."""
    if tujuan.exists() and tujuan.stat().st_size > 0:
        print("Sudah ada:", tujuan.name)
        return
    sementara = tujuan.with_name(tujuan.name + ".part")
    galat = None
    for url in urls:
        try:
            print("Mengunduh", url)
            req = urllib.request.Request(url, headers={"User-Agent": "etl-padi/1.0"})
            with urllib.request.urlopen(req, timeout=120) as r, open(sementara, "wb") as f:
                total, tertulis = int(r.headers.get("Content-Length") or 0), 0
                while blok := r.read(8 * 1024 * 1024):
                    f.write(blok)
                    tertulis += len(blok)
            if total and tertulis != total:
                raise IOError(f"unduhan terpotong ({tertulis}/{total} byte)")
            sementara.replace(tujuan)
            return
        except Exception as e:  # coba URL cadangan
            galat = e
            print("  gagal:", e)
    raise SystemExit(f"Tidak bisa mengunduh {tujuan.name}: {galat}")


def main():
    for t in TAHUN:
        unduh(RAW / f"{t}.csv", f"{S3}/csv/by_year/{t}.csv", f"{S3}/csv/{t}.csv")
    unduh(REF / "stations.txt", f"{S3}/ghcnd-stations.txt")

    geo = REF / "provinsi.geojson"
    if not geo.exists():
        with urllib.request.urlopen(BATAS_API, timeout=60) as r:
            meta = json.load(r)
        unduh(geo, meta["gjDownloadURL"])

    files = file_raw()
    total_mb = sum(ukuran_mb(f) for f in files)
    print(f"Ukuran data mentah: {total_mb:,.1f} MB")
    if total_mb <= 5000:
        print("PERINGATAN: ukuran data mentah belum melebihi 5000 MB.")

    with open(files[0]) as f:
        ada_header = f.readline().startswith("ID,")
    print("Baris pertama berupa header:", ada_header)

    spark = buat_spark("01-ingestion-eda")
    raw = spark.read.csv(files, header=ada_header, schema=SKEMA, enforceSchema=True)
    raw.printSchema()
    print("Partisi:", raw.rdd.getNumPartitions())

    (raw.withColumn("YEAR", F.substring("DATE", 1, 4).cast("int"))
        .write.mode("overwrite").partitionBy("YEAR").parquet(str(BRONZE)))
    bronze = spark.read.parquet(str(BRONZE))

    jumlah = bronze.count()
    print("Jumlah baris:", f"{jumlah:,}")
    kosong = bronze.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in bronze.columns]).first().asDict()
    print("Nilai kosong per kolom (Q_FLAG kosong = lolos kualitas):")
    for k, v in kosong.items():
        print(f"  {k:11s} {v:,}")

    indo = (bronze.filter(F.col("ID").startswith("ID"))
            .groupBy("YEAR", "ELEMENT").count().orderBy("YEAR", "ELEMENT"))
    baris = indo.collect()
    indo.show(100)

    with open(HASIL / "eda_ringkasan.json", "w") as f:
        json.dump({"ukuran_raw_mb": round(total_mb, 1), "jumlah_baris": jumlah, "nilai_kosong": kosong,
                   "indonesia_per_tahun_elemen": [r.asDict() for r in baris]}, f, indent=2)
    print(f"Ukuran Bronze: {ukuran_mb(BRONZE):,.1f} MB")
    spark.stop()


if __name__ == "__main__":
    main()
