"""Tahap 2: data referensi, Silver (bersih), Gold (join), analisis Spark SQL."""
import csv
import json
import re

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from common import (BPS_DIR, BRONZE, GOLD, HASIL, REF, SILVER, TAHUN, buat_spark, nama_provinsi)

PADI_CSV = REF / "padi_bps.csv"
MAP_CSV = REF / "stasiun_provinsi.csv"


# ---------- Data padi BPS ----------
def angka(teks):
    """Terima 1.714.437,60 (format Indonesia), 1714437.60, atau sel Excel."""
    if isinstance(teks, (int, float)):
        return None if teks != teks else float(teks)
    s = str(teks).strip().replace(" ", "").replace("\xa0", "")
    if "," in s and "." in s:
        s = s.replace(".", "").replace(",", ".") if s.rfind(",") > s.rfind(".") else s.replace(",", "")
    elif s.count(",") > 1:
        s = s.replace(",", "")
    elif "," in s:
        s = s.replace(",", ".")
    elif s.count(".") > 1 or re.fullmatch(r"\d{1,3}\.\d{3}", s):
        s = s.replace(".", "")
    try:
        return float(s)
    except ValueError:
        return None


def baca_tabel(path):
    if path.suffix.lower() in (".xlsx", ".xls"):
        import pandas as pd  # file kecil, bukan data utama
        return pd.read_excel(path, header=None).fillna("").values.tolist()
    teks = path.read_text(encoding="utf-8-sig", errors="replace")
    pemisah = max([",", ";", "\t"], key=teks.count) if "\t" in teks or ";" in teks else ","
    return list(csv.reader(teks.splitlines(), delimiter=pemisah))


def siapkan_padi():
    """Gabungkan unduhan BPS (satu file per tahun) menjadi padi_bps.csv."""
    files = sorted(f for f in BPS_DIR.iterdir() if f.suffix.lower() in (".csv", ".xlsx", ".xls"))
    if not files:
        if PADI_CSV.exists():
            print("Memakai", PADI_CSV)
            return
        raise SystemExit(
            f"\nData BPS belum ada. Unduh tabel 'Luas Panen, Produktivitas, dan Produksi Padi Menurut\n"
            f"Provinsi' untuk tiap tahun {TAHUN[0]}-{TAHUN[-1]} dari bps.go.id, lalu simpan di\n"
            f"{BPS_DIR} dengan nama padi_2019.csv, padi_2020.csv, dst. (CSV atau XLSX).")

    total = {}  # (provinsi, tahun) -> [luas, produksi]
    for f in files:
        cocok = re.findall(r"20\d\d", f.stem)
        if len(cocok) != 1:
            raise SystemExit(f"Nama file harus memuat tepat satu tahun (mis. padi_2019.csv): {f.name}")
        tahun = int(cocok[0])
        terbaca = set()
        for baris in baca_tabel(f):
            if not baris:
                continue
            posisi = next((i for i, s in enumerate(baris[:3])
                           if nama_provinsi(re.sub(r"^\s*\d+[.)]?\s*", "", str(s)))), None)
            if posisi is None:
                continue
            prov = nama_provinsi(re.sub(r"^\s*\d+[.)]?\s*", "", str(baris[posisi])))
            nilai = [angka(s) for s in baris[posisi + 1:posisi + 4]]
            if len(nilai) < 3 or nilai[0] is None or nilai[2] is None:
                print(f"  dilewati (angka tidak lengkap): {f.name} {prov}")
                continue
            luas, produktivitas, produksi = nilai
            # Pastikan urutan kolom: produksi = luas x produktivitas / 10
            if produktivitas and abs(luas * produktivitas / 10 - produksi) > 0.02 * produksi + 1:
                raise SystemExit(f"{f.name} ({prov}): urutan kolom harus luas panen, produktivitas, produksi.")
            isi = total.setdefault((prov, tahun), [0.0, 0.0])
            isi[0] += luas
            isi[1] += produksi
            terbaca.add(prov)
        print(f"{f.name}: {len(terbaca)} provinsi (tahun {tahun})")
        if len(terbaca) < 34:
            print("  PERINGATAN: kurang dari 34 provinsi, periksa file ini.")

    kurang = sorted(set(TAHUN) - {t for _, t in total})
    if kurang:
        raise SystemExit(f"Data BPS untuk tahun {kurang} belum ada di {BPS_DIR}")
    with open(PADI_CSV, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["provinsi", "tahun", "luas_panen_ha", "produktivitas_ku_ha", "produksi_ton"])
        for (prov, tahun), (luas, produksi) in sorted(total.items()):
            if tahun in TAHUN:
                w.writerow([prov, tahun, round(luas, 2),
                            round(produksi * 10 / luas, 2) if luas else "", round(produksi, 2)])


# ---------- Pemetaan stasiun -> provinsi ----------
def dalam_ring(x, y, ring):
    di_dalam, j = False, len(ring) - 1
    for i in range(len(ring)):
        xi, yi = ring[i][:2]
        xj, yj = ring[j][:2]
        if (yi > y) != (yj > y) and x < (xj - xi) * (y - yi) / (yj - yi) + xi:
            di_dalam = not di_dalam
        j = i
    return di_dalam


def muat_batas():
    data = json.loads((REF / "provinsi.geojson").read_text(encoding="utf-8"))
    hasil, asing = [], []
    for f in data["features"]:
        nama = f["properties"].get("shapeName", "")
        prov = nama_provinsi(nama)
        if not prov:
            asing.append(nama)
            continue
        g = f["geometry"]
        poligon = [g["coordinates"]] if g["type"] == "Polygon" else g["coordinates"]
        hasil.append((prov, poligon))
    if asing:
        print("PERINGATAN: nama wilayah belum dikenali (tambahkan aliasnya di common.py):", asing)
    return hasil


def cari_provinsi(lon, lat, batas):
    for prov, poligon in batas:
        for p in poligon:
            if dalam_ring(lon, lat, p[0]) and not any(dalam_ring(lon, lat, h) for h in p[1:]):
                return prov, "di_dalam_batas"
    # Stasiun pesisir bisa jatuh sedikit di luar garis pantai: ambil titik batas terdekat
    jarak, prov = min(((pt[0] - lon) ** 2 + (pt[1] - lat) ** 2, prov)
                      for prov, poligon in batas for p in poligon for pt in p[0])
    return (prov, "terdekat") if jarak <= 0.5 ** 2 else (None, "tidak_terpetakan")


def siapkan_mapping(spark):
    if MAP_CSV.exists():
        print("Memakai pemetaan yang sudah ada:", MAP_CSV)
        return
    stasiun = spark.read.text(str(REF / "stations.txt")).select(
        F.trim(F.substring("value", 1, 11)).alias("station_id"),
        F.substring("value", 13, 8).cast("double").alias("lat"),
        F.substring("value", 22, 9).cast("double").alias("lon"),
        F.trim(F.substring("value", 42, 30)).alias("nama"),
    ).filter(F.col("station_id").startswith("ID")).orderBy("station_id").collect()
    batas = muat_batas()
    with open(MAP_CSV, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["station_id", "provinsi", "nama_stasiun", "lat", "lon", "metode"])
        for s in stasiun:
            prov, metode = cari_provinsi(s.lon, s.lat, batas)
            w.writerow([s.station_id, prov or "", s.nama, s.lat, s.lon, metode])
    print(f"{len(stasiun)} stasiun Indonesia dipetakan. PERIKSA MANUAL: {MAP_CSV}")


def buat_silver(spark):
    silver = (spark.read.parquet(str(BRONZE))
              .filter(F.col("ID").startswith("ID"))
              .filter(F.col("Q_FLAG").isNull())
              .filter(F.col("ELEMENT").isin("PRCP", "TAVG", "TMAX", "TMIN"))
              .withColumn("nilai", F.col("DATA_VALUE") / 10.0)   # 0,1 mm / 0,1 C
              .withColumn("tanggal", F.to_date("DATE", "yyyyMMdd"))
              .dropDuplicates(["ID", "tanggal", "ELEMENT"]))
    harian = silver.groupBy("ID", "YEAR", "tanggal").agg(
        *[F.max(F.when(F.col("ELEMENT") == e, F.col("nilai"))).alias(e)
          for e in ["PRCP", "TAVG", "TMAX", "TMIN"]])
    harian.write.mode("overwrite").partitionBy("YEAR").parquet(str(SILVER))


def buat_gold(spark):
    harian = spark.read.parquet(str(SILVER))
    mapping = (spark.read.csv(str(MAP_CSV), header=True)
               .select("station_id", "provinsi").dropna().dropDuplicates(["station_id"]))
    skema_padi = StructType([
        StructField("provinsi", StringType()), StructField("tahun", IntegerType()),
        StructField("luas_panen_ha", DoubleType()), StructField("produktivitas_ku_ha", DoubleType()),
        StructField("produksi_ton", DoubleType())])
    padi = spark.read.csv(str(PADI_CSV), header=True, schema=skema_padi)

    # Syarat minimal 180 hari diterapkan terpisah per variabel agar data suhu tidak ikut terbuang
    stasiun_tahun = (harian.groupBy("ID", "YEAR").agg(
        F.count("PRCP").alias("hari_hujan_tercatat"),
        F.count("TAVG").alias("hari_suhu_tercatat"),
        F.when(F.count("PRCP") >= 180, F.avg("PRCP")).alias("hujan_harian"),
        F.when(F.count("TAVG") >= 180, F.avg("TAVG")).alias("suhu_rata"),
        F.when(F.count("TMAX") >= 180, F.avg("TMAX")).alias("suhu_maks"),
        F.when(F.count("TMIN") >= 180, F.avg("TMIN")).alias("suhu_min"))
        .filter("hujan_harian IS NOT NULL OR suhu_rata IS NOT NULL OR suhu_maks IS NOT NULL OR suhu_min IS NOT NULL"))
    cuaca = (stasiun_tahun
             .join(F.broadcast(mapping), stasiun_tahun.ID == mapping.station_id)
             .groupBy("provinsi", F.col("YEAR").alias("tahun"))
             .agg(*[F.avg(c).alias(c) for c in ["hujan_harian", "suhu_rata", "suhu_maks", "suhu_min"]],
                  F.countDistinct("ID").alias("jumlah_stasiun")))
    gold = padi.join(cuaca, ["provinsi", "tahun"], "left").cache()
    gold.write.mode("overwrite").parquet(str(GOLD))
    return gold


def simpan_csv(df, path):
    """Hanya untuk hasil agregasi kecil."""
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        w.writerows(df.collect())


def analisis(spark, gold):
    gold.createOrReplaceTempView("gold")
    nasional = spark.sql("""
        SELECT tahun, SUM(luas_panen_ha) AS luas_panen_ha, SUM(produksi_ton) AS produksi_ton,
               SUM(produksi_ton) * 10 / SUM(luas_panen_ha) AS produktivitas_ku_ha
        FROM gold GROUP BY tahun ORDER BY tahun""")
    nasional.show()
    simpan_csv(nasional, HASIL / "tren_nasional.csv")
    simpan_csv(gold.orderBy("provinsi", "tahun"), HASIL / "gold_provinsi_tahun.csv")

    # Korelasi gabungan, dan korelasi "dalam provinsi" (selisih dari rata-rata tiap provinsi)
    hasil = []
    for x in ["hujan_harian", "suhu_rata"]:
        for y in ["produksi_ton", "produktivitas_ku_ha"]:
            d = gold.dropna(subset=[x, y])
            n = d.count()
            r = d.stat.corr(x, y) if n > 2 else None
            rata = d.groupBy("provinsi").agg(F.avg(x).alias("mx"), F.avg(y).alias("my"),
                                             F.count("*").alias("k")).filter("k >= 3")
            dalam = d.join(F.broadcast(rata), "provinsi").select(
                (F.col(x) - F.col("mx")).alias("dx"), (F.col(y) - F.col("my")).alias("dy"))
            r_dalam = dalam.agg(F.corr("dx", "dy")).first()[0]
            hasil.append((x, y, n, r, r_dalam))
    with open(HASIL / "korelasi.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["variabel_cuaca", "variabel_padi", "n", "r_gabungan", "r_dalam_provinsi"])
        w.writerows(hasil)
    for h in hasil:
        print(h)


def main():
    if not BRONZE.exists():
        raise SystemExit("Bronze belum ada, jalankan 01_ingestion_eda.py dulu.")
    siapkan_padi()
    spark = buat_spark("02-etl")
    siapkan_mapping(spark)
    buat_silver(spark)
    gold = buat_gold(spark)
    total = gold.count()
    kosong_hujan = gold.filter("hujan_harian IS NULL").count()
    kosong_suhu = gold.filter("suhu_rata IS NULL").count()
    print(f"Baris Gold: {total}, tanpa hujan (>=180 hr): {kosong_hujan}, tanpa suhu (>=180 hr): {kosong_suhu}")
    (HASIL / "gold_ringkasan.json").write_text(json.dumps({"baris_gold": total, "tanpa_cuaca": kosong_suhu, "tanpa_hujan": kosong_hujan, "tanpa_suhu": kosong_suhu}))
    analisis(spark, gold)
    gold.explain()
    spark.stop()


if __name__ == "__main__":
    main()
