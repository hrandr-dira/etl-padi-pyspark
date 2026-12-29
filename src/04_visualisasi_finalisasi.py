"""Tahap 4: grafik dari hasil agregasi kecil dan ringkasan akhir."""
import csv
import json

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from common import HASIL

WARNA, TINTA, GRID = "#2a78d6", "#52514e", "#e1e0d9"
plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False, "axes.edgecolor": GRID,
                     "text.color": TINTA, "axes.labelcolor": TINTA, "xtick.color": TINTA,
                     "ytick.color": TINTA, "figure.dpi": 150})


def baca(nama):
    path = HASIL / nama
    if not path.exists():
        raise SystemExit(f"{path} belum ada. Jalankan tahap 2 dan 3 dulu.")
    with open(path) as f:
        return list(csv.DictReader(f))


def num(s):
    return float(s) if s not in ("", None) else None


def simpan(fig, nama):
    fig.tight_layout()
    fig.savefig(HASIL / nama, bbox_inches="tight")
    plt.close(fig)
    print("Grafik:", HASIL / nama)


def grafik_tren(nasional):
    tahun = [int(r["tahun"]) for r in nasional]
    for kolom, bagi, judul, satuan, nama in [
        ("produksi_ton", 1e6, "Produksi padi nasional", "juta ton GKG", "01_tren_produksi.png"),
        ("luas_panen_ha", 1e6, "Luas panen nasional", "juta hektare", "01b_tren_luas_panen.png"),
        ("produktivitas_ku_ha", 1, "Produktivitas padi nasional", "ku/ha", "01c_tren_produktivitas.png")]:
        nilai = [float(r[kolom]) / bagi for r in nasional]
        fig, ax = plt.subplots(figsize=(8, 4))
        ax.plot(tahun, nilai, marker="o", markersize=8, linewidth=2, color=WARNA)
        for i in (0, -1):
            ax.annotate(f"{nilai[i]:.2f}", (tahun[i], nilai[i]), textcoords="offset points", xytext=(0, 9), ha="center")
        ax.set(title=f"{judul}, {tahun[0]}-{tahun[-1]}", ylabel=satuan, xticks=tahun)
        ax.margins(y=0.2)
        ax.grid(axis="y", color=GRID)
        simpan(fig, nama)


def grafik_provinsi(gold):
    akhir = max(int(r["tahun"]) for r in gold)
    top = sorted((r for r in gold if int(r["tahun"]) == akhir),
                 key=lambda r: float(r["produksi_ton"]), reverse=True)[:10]
    fig, ax = plt.subplots(figsize=(8, 5))
    batang = ax.barh([r["provinsi"] for r in top][::-1],
                     [float(r["produksi_ton"]) / 1e6 for r in top][::-1], color=WARNA, height=0.7)
    ax.bar_label(batang, fmt="%.2f", padding=3)
    ax.set(title=f"10 provinsi produksi padi tertinggi, {akhir}", xlabel="juta ton GKG")
    simpan(fig, "02_top10_provinsi.png")

    # Tren produktivitas semua provinsi (small multiples)
    provinsi = sorted({r["provinsi"] for r in gold})
    kolom = 6
    baris = -(-len(provinsi) // kolom)
    fig, axes = plt.subplots(baris, kolom, figsize=(14, 2 * baris), sharex=True, sharey=True, squeeze=False)
    for ax, p in zip(axes.flat, provinsi):
        d = sorted((int(r["tahun"]), float(r["produktivitas_ku_ha"])) for r in gold
                   if r["provinsi"] == p and r["produktivitas_ku_ha"])
        ax.plot([a for a, _ in d], [b for _, b in d], color=WARNA, linewidth=2)
        ax.set_title(p, fontsize=8)
        ax.tick_params(labelsize=7)
        ax.grid(axis="y", color=GRID)
    for ax in axes.flat[len(provinsi):]:
        ax.axis("off")
    fig.suptitle("Produktivitas padi per provinsi (ku/ha)")
    simpan(fig, "02b_tren_provinsi.png")


def grafik_scatter(gold):
    for x, label, nama in [("hujan_harian", "Rata-rata curah hujan harian (mm)", "03_hujan_vs_produktivitas.png"),
                           ("suhu_rata", "Suhu rata-rata (°C)", "03b_suhu_vs_produktivitas.png")]:
        d = [(num(r[x]), num(r["produktivitas_ku_ha"])) for r in gold]
        d = [(a, b) for a, b in d if a is not None and b is not None]
        fig, ax = plt.subplots(figsize=(7, 5))
        ax.scatter([a for a, _ in d], [b for _, b in d], s=36, color=WARNA, alpha=0.7,
                   edgecolors="white", linewidths=1)
        ax.set(title=f"{label.split(' (')[0]} vs produktivitas (n={len(d)})", xlabel=label,
               ylabel="Produktivitas (ku/ha)")
        ax.grid(color=GRID)
        simpan(fig, nama)


def grafik_benchmark(bench):
    d = [r for r in bench if r["waktu_median_detik"]]
    fig, ax = plt.subplots(figsize=(9, 0.4 * len(d) + 1.5))
    batang = ax.barh([f'{r["skenario"]} ({r["data"]})' for r in d][::-1],
                     [float(r["waktu_median_detik"]) for r in d][::-1], color=WARNA, height=0.7)
    ax.bar_label(batang, fmt="%.2f", padding=3)
    ax.set(title="Waktu eksekusi (median 3 kali)", xlabel="detik")
    simpan(fig, "04_benchmark.png")


def tabel(rows):
    k = list(rows[0])
    return "\n".join(["| " + " | ".join(k) + " |", "|" + "---|" * len(k)]
                     + ["| " + " | ".join(str(r[c]) for c in k) + " |" for r in rows])


def main():
    nasional, gold = baca("tren_nasional.csv"), baca("gold_provinsi_tahun.csv")
    korelasi, bench = baca("korelasi.csv"), baca("benchmark.csv")
    grafik_tren(nasional)
    grafik_provinsi(gold)
    grafik_scatter(gold)
    grafik_benchmark(bench)

    eda = json.loads((HASIL / "eda_ringkasan.json").read_text())
    g = json.loads((HASIL / "gold_ringkasan.json").read_text())
    awal, akhir = nasional[0], nasional[-1]
    ubah = (float(akhir["produksi_ton"]) / float(awal["produksi_ton"]) - 1) * 100
    teks = f"""# Ringkasan hasil

- Data mentah: {eda['ukuran_raw_mb']:,} MB, {eda['jumlah_baris']:,} baris
- Gold: {g['baris_gold']} baris provinsi-tahun, {g['tanpa_cuaca']} tanpa data cuaca
- Produksi nasional {awal['tahun']}: {float(awal['produksi_ton'])/1e6:.2f} juta ton; {akhir['tahun']}: {float(akhir['produksi_ton'])/1e6:.2f} juta ton ({ubah:+.1f}%)

## Korelasi cuaca dan padi
{tabel(korelasi)}

## Benchmark
{tabel(bench)}

## Keterbatasan
- Korelasi bukan sebab akibat.
- Stasiun cuaca tidak tersebar merata dan tidak selalu berada di sentra padi.
- Irigasi, pupuk, varietas, dan hama tidak dianalisis.
- Spark berjalan dalam mode lokal (satu mesin), bukan klaster.
- Hasil benchmark dipengaruhi cache sistem operasi dan spesifikasi mesin.
"""
    (HASIL / "ringkasan.md").write_text(teks, encoding="utf-8")
    print("Ringkasan:", HASIL / "ringkasan.md")


if __name__ == "__main__":
    main()
