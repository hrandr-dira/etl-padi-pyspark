# ETL Padi PySpark

Analisis produksi padi dan faktor lingkungan di Indonesia, 2019-2025.

## Latar belakang
Proyek menjawab: (1) tren luas panen, produktivitas, dan produksi padi per provinsi;
(2) hubungan curah hujan dan suhu dengan padi; (3) perbandingan Pandas vs PySpark dan CSV vs Parquet.

## Sumber data
| Data | Tautan |
|---|---|
| Cuaca harian GHCN-Daily (data utama) | https://registry.opendata.aws/noaa-ghcn/ |
| File per tahun | https://noaa-ghcn-pds.s3.amazonaws.com/csv/by_year/2019.csv (ganti tahunnya) |
| Daftar stasiun | https://noaa-ghcn-pds.s3.amazonaws.com/ghcnd-stations.txt |
| Padi per provinsi (BPS) | https://www.bps.go.id |
| Batas provinsi (geoBoundaries, ODbL) | https://www.geoboundaries.org/api/current/gbOpen/IDN/ADM1/ |

## Alur
CSV mentah -> Bronze (Parquet per tahun) -> Silver (cuaca Indonesia bersih) -> Gold (join padi) -> grafik

## Cara menjalankan (Google Colab)
1. Unggah zip proyek, lalu: `!unzip -q etl-padi-pyspark.zip && pip install -q -r etl-padi-pyspark/requirements.txt`
2. Unduh tabel BPS "Luas Panen, Produktivitas, dan Produksi Padi Menurut Provinsi" tiap tahun
   2019-2025, simpan di `data/ref/bps/` sebagai `padi_2019.csv` ... `padi_2025.csv` (atau .xlsx).
   Urutan kolom: provinsi, luas panen (ha), produktivitas (ku/ha), produksi (ton).
3. `!python etl-padi-pyspark/run_all.py` (atau jalankan skrip di `src/` satu per satu).
4. Periksa `data/ref/stasiun_provinsi.csv` (dibuat otomatis). Bila diubah, ulangi tahap 2 dan 4.

Butuh ruang disk lebih dari ukuran data mentah (sekitar 9,5 GB) ditambah Bronze.

## Hasil benchmark dan kesimpulan
Lihat `hasil/ringkasan.md` setelah dijalankan. Tulis kesimpulan kelompok di sini.

## Kontribusi anggota
| Nama | Peran | Kontribusi |
|---|---|---|
