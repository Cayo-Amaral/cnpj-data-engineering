import logging
import zipfile
from pathlib import Path

logger = logging.getLogger(__name__)

def extract_zip(source: Path, destination: Path) -> list[Path]:
    destination.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(source, "r") as zip_file:
        files = zip_file.infolist()

        corrupted_file = zip_file.testzip()

        if corrupted_file:
            raise ValueError(f"Corrupted file inside ZIP: {corrupted_file}")

        for file in files:
            target = (destination / file.filename).resolve()

            if not target.is_relative_to(destination.resolve()):
                raise ValueError(f"Unsafe path inside ZIP: {file.filename}")
            
        zip_file.extractall(destination)

    extracted_files = [destination / file.filename for file in files if not file.is_dir()]

    logger.info(f"Extracted {len(extracted_files)} files from {source} to {destination}")

    return extracted_files

    