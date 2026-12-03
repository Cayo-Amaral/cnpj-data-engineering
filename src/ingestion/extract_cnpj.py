from pathlib import Path

from src.ingestion.download import download_file

BASE_URL = "https://dados-abertos-rf-cnpj.casadosdados.com.br/arquivos/2026-11-16"

def get_file_url(filename: str) -> str:
    if Path(filename).name != filename:
        raise ValueError("Filename is not valid.")
    
    return f"{BASE_URL}/{filename}"

def extract_file(url: str, destination: Path) -> Path:
    return download_file(url, destination)

def extract_cnpj(filename: str) -> Path:
    url = get_file_url(filename)
    destination = Path(f"/opt/airflow/data/bronze/{filename}")

    return extract_file(url, destination)
