"""Jalankan semua tahap berurutan: python run_all.py"""
import subprocess
import sys
from pathlib import Path

for skrip in ["01_ingestion_eda.py", "02_etl_silver_gold.py", "03_benchmarking.py", "04_visualisasi_finalisasi.py"]:
    print(f"\n========== {skrip} ==========", flush=True)
    subprocess.run([sys.executable, str(Path(__file__).parent / "src" / skrip)], check=True)
