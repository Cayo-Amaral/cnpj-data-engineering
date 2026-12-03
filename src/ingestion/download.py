import logging
from pathlib import Path

import requests

logger = logging.getLogger(__name__)

def download_file(url: str, destination: Path) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temp_destination = destination.with_suffix(destination.suffix + ".tmp")

    try:
        logger.info(f"Starting download: {url}")

        with requests.get(url, stream=True, timeout=(10, 120)) as response:
            response.raise_for_status()

            with temp_destination.open("wb") as f:
                for chunk in response.iter_content(chunk_size= 1024 * 1024):
                    if chunk:
                        f.write(chunk)

        temp_destination.replace(destination)

        logger.info(f"Download completed: {destination}")

        return destination
    
    except Exception:
        logger.exception(f"Error occurred while downloading file from {url}.")

        if temp_destination.exists():
            temp_destination.unlink()
            
        raise