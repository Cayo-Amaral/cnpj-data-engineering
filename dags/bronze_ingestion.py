
import logging
import zipfile
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

from src.ingestion.extract_cnpj import extract_cnpj
from src.ingestion.extract_zip import extract_zip


logger = logging.getLogger(__name__)

BRONZE_PATH = Path("/opt/airflow/data/bronze")


def download_if_missing(filename: str) -> Path:
    """
    Reuse an existing valid ZIP or download it if necessary.
    """
    destination = BRONZE_PATH / filename

    if destination.exists() and zipfile.is_zipfile(destination):
        logger.info("ZIP already exists. Skipping download: %s", destination)
        return destination

    logger.info("Downloading %s", filename)
    return extract_cnpj(filename)


def extract_if_needed(zip_path: Path, destination: Path) -> None:
    """
    Extract a ZIP only when its contents are missing or incomplete.
    """
    with zipfile.ZipFile(zip_path, "r") as zip_file:
        files = [item for item in zip_file.infolist() if not item.is_dir()]

        destination_resolved = destination.resolve()
        already_extracted = bool(files)

        for item in files:
            target = (destination / item.filename).resolve()

            # Prevent unsafe paths from being checked or extracted.
            try:
                target.relative_to(destination_resolved)
            except ValueError:
                raise ValueError(
                    f"Unsafe path found in ZIP archive: {item.filename}"
                )

            if not target.is_file() or target.stat().st_size != item.file_size:
                already_extracted = False
                break

    if already_extracted:
        logger.info("Files already extracted. Skipping: %s", destination)
        return

    logger.info("Extracting %s into %s", zip_path, destination)

    extracted_files = extract_zip(
        source=zip_path,
        destination=destination,
    )

    logger.info("Extracted %s files into %s", len(extracted_files), destination)


@dag(
    dag_id="bronze_ingestion",
    description="Download and extract CNPJ datasets",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 3, tz="America/Sao_Paulo"),
    catchup=False,
    tags=["bronze", "ingestion", "cnpj"],
)
def bronze_ingestion():

    # COMPANIES

    @task
    def download_companies():
        return str(download_if_missing("Empresas0.zip"))

    @task
    def extract_companies(zip_path: str):
        extract_if_needed(
            Path(zip_path),
            BRONZE_PATH / "companies",
        )

    # ESTABLISHMENTS

    @task
    def download_establishments():
        return str(download_if_missing("Estabelecimentos0.zip"))

    @task
    def extract_establishments(zip_path: str):
        extract_if_needed(
            Path(zip_path),
            BRONZE_PATH / "establishments",
        )

    # PARTNERS

    @task
    def download_partners():
        return str(download_if_missing("Socios0.zip"))

    @task
    def extract_partners(zip_path: str):
        extract_if_needed(
            Path(zip_path),
            BRONZE_PATH / "partners",
        )

    # TASK DEPENDENCIES

    companies_zip = download_companies()
    extract_companies(companies_zip)

    establishments_zip = download_establishments()
    extract_establishments(establishments_zip)

    partners_zip = download_partners()
    extract_partners(partners_zip)


bronze_ingestion()
