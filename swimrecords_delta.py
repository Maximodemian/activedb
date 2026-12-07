#!/usr/bin/env python3
"""Comparar un récord absoluto de Suite con una página pública, sin escritura."""

import argparse
import json
import os
import re
import sys
from datetime import datetime

import requests
from bs4 import BeautifulSoup

SUITE_URL = "https://kwobrcdhsoqfhwjykfsf.supabase.co"
SOURCE_URL = "https://swimrecords.com.ar/records"
STROKES = {"Libre": "libre", "Espalda": "espalda", "Pecho": "pecho",
           "Mariposa": "mariposa", "Combinado": "combinado"}
COURSES = {"LCM": "pileta-larga", "SCM": "pileta-corta"}
MAX_PAGE_BYTES = 2 * 1024 * 1024


def event_url(row):
    is_absolute = (row.get("record_scope"), row.get("record_type"), row.get("category")) in {
        ("Nacional", "Récord Absoluto", "Mayores"),
        ("Argentina", "Récord Argentino", "Open"),
        ("Argentina", "Récord Argentino SC", "Open"),
    }
    course = row.get("pool_length")
    gender = row.get("gender")
    stroke = row.get("stroke")
    distance = row.get("distance")
    if (not is_absolute or row.get("type_probe") != "individual" or course not in COURSES
            or (row.get("record_scope") == "Argentina" and
                (row.get("record_type") == "Récord Argentino SC") != (course == "SCM"))
            or gender not in ("F", "M") or stroke not in STROKES
            or type(distance) is not int or distance not in (50, 100, 200, 400, 800, 1500)):
        raise ValueError("El registro no identifica un récord argentino absoluto individual compatible.")
    return f"{SOURCE_URL}/{COURSES[course]}/{distance}-{STROKES[stroke]}"


def parse_candidate(content, row):
    soup = BeautifulSoup(content, "html.parser")
    section = soup.select_one("main.seo-content")
    canonical = soup.select_one('link[rel="canonical"]')
    if not section or not canonical or canonical.get("href") != event_url(row):
        raise ValueError("La página no identifica la prueba solicitada o carece del resumen esperado.")
    label = "Absolutos femenino" if row["gender"] == "F" else "Absolutos masculino"
    matches = [item.get_text(" ", strip=True) for item in section.select(":scope > ul > li")
               if item.get_text(" ", strip=True).startswith(label + ":")]
    if len(matches) != 1:
        raise ValueError(f"La página no contiene exactamente una marca para {label}.")
    match = re.fullmatch(
        re.escape(label) + r":\s*(\d{2}):(\d{2})\.(\d{2})\s+—\s+(.+?)\s+\(([^()]*)\),\s+(\d{2}/\d{2}/\d{4})",
        matches[0],
    )
    if not match:
        raise ValueError(f"Formato inesperado en la marca {label}.")
    minutes, seconds, hundredths = map(int, match.group(1, 2, 3))
    if seconds >= 60 or minutes * 60 + seconds == 0:
        raise ValueError("Tiempo de la fuente inválido.")
    try:
        record_date = datetime.strptime(match.group(6), "%d/%m/%Y").date().isoformat()
    except ValueError as exc:
        raise ValueError("Fecha de la fuente inválida.") from exc
    return {
        "time_clock": f"{minutes:02d}:{seconds:02d}.{hundredths:02d}",
        "time_ms": (minutes * 60 + seconds) * 1000 + hundredths * 10,
        "athlete_name": match.group(4), "club": match.group(5), "record_date": record_date,
    }


def fetch_record(record_id, key):
    response = requests.get(
        SUITE_URL + "/rest/v1/records_standards",
        headers={"apikey": key, "Authorization": f"Bearer {key}"},
        params={"id": f"eq.{record_id}", "select": "id,record_scope,record_type,category,pool_length,gender,stroke,distance,type_probe,time_ms,time_clock,record_date,athlete_name,verified"},
        timeout=(10, 30), allow_redirects=False,
    )
    response.raise_for_status()
    if response.status_code != 200:
        raise ValueError(f"Respuesta inesperada de Suite: HTTP {response.status_code}")
    rows = response.json()
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        raise ValueError("El ID no identifica un único récord en Suite.")
    return rows[0]


def fetch_page(url):
    with requests.get(url, headers={"User-Agent": "MDV-Records-Diagnostic/1.0"},
                      timeout=(10, 30), allow_redirects=False, stream=True) as response:
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError(f"Respuesta inesperada de SwimRecords: HTTP {response.status_code}")
        parts = []
        size = 0
        for chunk in response.iter_content(chunk_size=65536):
            size += len(chunk)
            if size > MAX_PAGE_BYTES:
                raise ValueError("La página supera el límite de tamaño.")
            parts.append(chunk)
    return b"".join(parts)


def compare(record, candidate, url):
    existing = record.get("time_ms")
    if type(existing) is not int or existing <= 0:
        raise ValueError("La marca existente no tiene un tiempo en milisegundos válido.")
    return {
        "source": "SwimRecords, fuente independiente; no confirma homologación",
        "source_url": url,
        "source_freshness": "La fecha de actualización de la página no está verificada",
        "existing": record,
        "candidate": candidate,
        "difference_ms_source_minus_suite": candidate["time_ms"] - existing,
        "writes": False,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--record-id", type=int, help="ID de un récord absoluto individual en Suite")
    source.add_argument("--stdin-record", action="store_true", help="Leer una sola fila JSON desde stdin")
    args = parser.parse_args(argv)
    if args.record_id is not None and args.record_id <= 0:
        parser.error("--record-id debe ser positivo")
    try:
        if args.stdin_record:
            records = json.load(sys.stdin)
            if not isinstance(records, list) or len(records) != 1 or not isinstance(records[0], dict):
                raise ValueError("La entrada debe contener una lista JSON con exactamente una fila.")
            record = records[0]
        else:
            key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "")
            if not key or os.environ.get("SUPABASE_URL", "").rstrip("/") != SUITE_URL:
                raise ValueError("Se requiere SUPABASE_URL de Suite y SUPABASE_SERVICE_ROLE_KEY.")
            record = fetch_record(args.record_id, key)
        url = event_url(record)
        candidate = parse_candidate(fetch_page(url), record)
        print(json.dumps(compare(record, candidate, url), ensure_ascii=False, indent=2))
        return 0
    except (ValueError, KeyError, TypeError, requests.RequestException) as exc:
        print(f"Error al comparar el récord: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
