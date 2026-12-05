import zipfile
from pathlib import Path

zip_path = Path("/opt/airflow/data/bronze/Estabelecimentos0.zip")

with zipfile.ZipFile(zip_path, "r") as zip_file:
    for file in zip_file.infolist():
        print(
            f"Arquivo: {file.filename} | "
            f"Tamanho: {file.file_size / 1024**3:.2f} GB"
        )