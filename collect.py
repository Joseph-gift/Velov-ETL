"""
Pipeline ETL Vélo'v : collecte de la disponibilité des stations à Lyon.

Source : data.grandlyon.com - "Stations Vélo'v de la Métropole de Lyon -
disponibilités temps réel" (Licence Ouverte 2.0).
"""

import json
import logging
import time
from pathlib import Path

import requests

# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #

BASE_DIR = Path(__file__).resolve().parent

SOURCE_URL = (
    "https://data.grandlyon.com/geoserver/metropole-de-lyon/ows"
    "?SERVICE=WFS&VERSION=2.0.0&request=GetFeature"
    "&typename=metropole-de-lyon:jcd_jcdecaux.jcdvelov"
    "&outputFormat=application/json&SRSNAME=EPSG:4326"
)
HTTP_TIMEOUT = 30   # secondes
HTTP_RETRIES = 3
RAW_DUMP = BASE_DIR / "data" / "last_response.json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("velov")


# --------------------------------------------------------------------------- #
# EXTRACT
# --------------------------------------------------------------------------- #

def extract(url: str = SOURCE_URL) -> dict:
    """Télécharge le GeoJSON des stations, avec plusieurs tentatives en cas d'échec."""
    last_error = None
    for attempt in range(1, HTTP_RETRIES + 1):
        try:
            resp = requests.get(
                url,
                timeout=HTTP_TIMEOUT,
                headers={"User-Agent": "velov-etl (projet etudiant)"},
            )
            resp.raise_for_status()
            data = resp.json()
            # Copie de la dernière réponse brute, pour pouvoir déboguer
            RAW_DUMP.parent.mkdir(parents=True, exist_ok=True)
            RAW_DUMP.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
            return data
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            log.warning("Tentative %d/%d échouée : %s", attempt, HTTP_RETRIES, exc)
            if attempt < HTTP_RETRIES:
                time.sleep(5 * attempt)
    raise RuntimeError(f"Impossible de récupérer les données : {last_error}")


if __name__ == "__main__":
    data = extract()
    log.info("%d stations reçues", len(data.get("features", [])))