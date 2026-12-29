# Ringkasan hasil

- Data mentah: 6,518.2 MB, 190,233,913 baris
- Gold: 170 baris provinsi-tahun, 9 tanpa data cuaca
- Produksi nasional 2020: 54.65 juta ton; 2024: 53.14 juta ton (-2.8%)

## Korelasi cuaca dan padi
| variabel_cuaca | variabel_padi | n | r_gabungan | r_dalam_provinsi |
|---|---|---|---|---|
| hujan_harian | produksi_ton | 0 |  |  |
| hujan_harian | produktivitas_ku_ha | 0 |  |  |
| suhu_rata | produksi_ton | 161 | -0.08762650463443998 | -0.17393151835570864 |
| suhu_rata | produktivitas_ku_ha | 161 | -0.024228152724245604 | 0.029852009871942402 |

## Benchmark
| skenario | data | waktu_median_detik | ukuran_disk_mb | status |
|---|---|---|---|---|
| Pandas, CSV | 1 tahun | 15.947 | 1271.4 | OK |
| Pandas, CSV | 3 tahun |  | 3886.8 | GAGAL: kehabisan memori |
| Pandas, CSV | 5 tahun |  | 6518.2 | GAGAL: kehabisan memori |
| PySpark, CSV | 1 tahun | 7.356 | 1271.4 | OK |
| PySpark, CSV | 3 tahun | 20.678 | 3886.8 | OK |
| PySpark, CSV | 5 tahun | 37.636 | 6518.2 | OK |
| Kueri PRCP: CSV | 5 tahun | 37.716 | 6518.2 | OK |
| Kueri PRCP: Parquet | 5 tahun | 4.452 | 712.8 | OK |
| Parquet, partition pruning YEAR=2024 | 1 tahun | 1.796 | 143.3 | OK |
| shuffle.partitions=8 | 5 tahun | 4.26 | 712.8 | OK |
| shuffle.partitions=16 | 5 tahun | 4.237 | 712.8 | OK |
| shuffle.partitions=64 | 5 tahun | 4.251 | 712.8 | OK |
| shuffle.partitions=200 | 5 tahun | 4.417 | 712.8 | OK |
| Tanpa cache | 5 tahun | 3.222 | 712.8 | OK |
| Dengan cache() | 5 tahun | 0.12 | 712.8 | OK |

## Keterbatasan
- Korelasi bukan sebab akibat.
- Stasiun cuaca tidak tersebar merata dan tidak selalu berada di sentra padi.
- Irigasi, pupuk, varietas, dan hama tidak dianalisis.
- Spark berjalan dalam mode lokal (satu mesin), bukan klaster.
- Hasil benchmark dipengaruhi cache sistem operasi dan spesifikasi mesin.
