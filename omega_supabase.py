#!/usr/bin/env python3
"""Guardar resultados LENEX de Omega como instantaneas, no como records."""

import argparse
import hashlib
import json
import os
import re
import sys
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urljoin
from xml.etree import ElementTree

import requests
from bs4 import BeautifulSoup

from scrape_omega import download, load_source, omega_url, parse_lenex


INDEX = "https://www.omegatiming.com/sports-timing-live-results/"
SUITE_URL = "https://kwobrcdhsoqfhwjykfsf.supabase.co"
DATE_PATTERN = re.compile(
    r"^([A-Za-z]+)\s+(\d{1,2})(?:st|nd|rd|th)?\s*(\d{4})?"
    r"(?:\s+to\s+(?:([A-Za-z]+)\s+)?(\d{1,2})(?:st|nd|rd|th)?\s*(\d{4})?)?"
    r"\s*(?:-|$)"
)


def event_end_date(text, index_year):
    match = DATE_PATTERN.match(text)
    if not match:
        raise ValueError(f"Fecha no reconocida en el indice de Omega: {text!r}")
    month, day, start_year, end_month, end_day, end_year = match.groups()
    try:
        start_month = datetime.strptime(month, "%B").month
        last_month = datetime.strptime(end_month or month, "%B").month
        if not start_year:
            start_year = int(end_year or index_year) - int(last_month < start_month)
        else:
            start_year = int(start_year)
        if not end_year:
            end_year = start_year + int(last_month < start_month)
        else:
            end_year = int(end_year)
        start = date(start_year, start_month, int(day))
        end = date(end_year, last_month, int(end_day or day))
    except ValueError as exc:
        raise ValueError(f"Fecha no reconocida en el indice de Omega: {text!r}") from exc
    if start > end or index_year not in (start.year, end.year):
        raise ValueError(f"Fecha fuera del ano del indice: {text!r}")
    return end


def discover_year(content, url, year, today, lookback):
    soup = BeautifulSoup(content, "html.parser")
    table = soup.select_one(".block-table")
    title = soup.select_one("h2.title-red")
    if table is None or title is None or title.get_text(strip=True) != str(year):
        raise ValueError(f"Indice Omega sin tabla o ano esperado: {url}")
    results = []
    for row in table.select("div.row"):
        sport = row.select_one("p.sport")
        if sport is None:
            continue
        sport_name = sport.get_text(" ", strip=True)
        if sport_name == "Swimming":
            links = row.select("h3.detail > a[href]")
        elif sport_name == "Multiple sports":
            links = row.select("h3.detail li.swimming a[href]")
            if not links:
                continue
        else:
            continue
        date_element = row.select_one("p.date")
        if date_element is None or len(links) != 1:
            raise ValueError("Evento de natacion sin fecha o enlace unico en indice Omega.")
        end = event_end_date(" ".join(date_element.get_text("").split()), year)
        if today - timedelta(days=lookback) <= end <= today:
            results.append(omega_url(urljoin(url, links[0]["href"])))
    return results


def discover(today, lookback=14):
    urls = []
    first_year = (today - timedelta(days=lookback)).year
    for year in range(first_year, today.year + 1):
        content, resolved = download(INDEX + str(year))
        urls.extend(discover_year(content, resolved, year, today, lookback))
    return sorted(set(urls))


def snapshot(page_url):
    content, source_url = load_source(page_url)
    results, skipped = parse_lenex(content, source_url)
    document = {
        "source": source_url,
        "stats": {"results": len(results), "excluded_status": skipped},
        "results": results,
    }
    canonical = json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return {
        "source_url": source_url,
        "content_sha256": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
        "page_url": page_url,
        "result_count": len(results),
        "snapshot": document,
        "observed_at": datetime.now(timezone.utc).isoformat(),
    }


def store(row, rest_url, key):
    endpoint = rest_url.rstrip("/") + "/omega_result_snapshots"
    headers = {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Prefer": "resolution=merge-duplicates,return=minimal",
    }
    response = requests.post(
        endpoint, headers=headers, params={"on_conflict": "source_url,content_sha256"},
        json=row, timeout=(10, 90), allow_redirects=False,
    )
    response.raise_for_status()
    if response.status_code not in (200, 201):
        raise ValueError(f"Respuesta inesperada al guardar Omega: HTTP {response.status_code}")
    response = requests.get(
        endpoint,
        headers={"apikey": key, "Authorization": f"Bearer {key}"},
        params={"source_url": "eq." + row["source_url"],
                "content_sha256": "eq." + row["content_sha256"],
                "select": "result_count,observed_at"},
        timeout=(10, 40), allow_redirects=False,
    )
    response.raise_for_status()
    records = response.json() if response.status_code == 200 else []
    if (not isinstance(records, list) or len(records) != 1
            or records[0]["result_count"] != row["result_count"]
            or datetime.fromisoformat(records[0]["observed_at"]) != datetime.fromisoformat(row["observed_at"])):
        raise ValueError("No se pudo verificar la instantanea Omega existente.")
    return "verificada en Supabase"


def check_connection(rest_url, key):
    response = requests.get(
        rest_url.rstrip("/") + "/omega_result_snapshots",
        headers={"apikey": key, "Authorization": f"Bearer {key}"},
        params={"select": "source_url", "limit": 1},
        timeout=(10, 40), allow_redirects=False,
    )
    response.raise_for_status()
    if response.status_code != 200 or not isinstance(response.json(), list):
        raise ValueError("Respuesta inesperada al verificar Supabase.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--url", action="append", help="Pagina o archivo LENEX de Omega; repetible")
    source.add_argument("--discover", action="store_true", help="Buscar eventos terminados en los ultimos 14 dias")
    source.add_argument("--check-connection", action="store_true", help="Comprobar acceso de lectura a la tabla")
    parser.add_argument("--upsert", action="store_true", help="Guardar en Supabase")
    args = parser.parse_args(argv)
    try:
        supabase_url = os.environ.get("SUPABASE_URL", "").rstrip("/")
        key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "")
        needs_credentials = args.upsert or args.check_connection
        if needs_credentials and (not supabase_url or not key):
            raise ValueError("Se requieren SUPABASE_URL y SUPABASE_SERVICE_ROLE_KEY.")
        if needs_credentials and supabase_url != SUITE_URL:
            raise ValueError("SUPABASE_URL no apunta al proyecto Suite esperado.")
        if args.check_connection:
            if args.upsert:
                raise ValueError("--check-connection no admite --upsert.")
            check_connection(supabase_url + "/rest/v1", key)
            print("Acceso a la tabla Omega verificado en Supabase.")
            return 0
        urls = args.url or discover(datetime.now(timezone.utc).date())
        if not urls:
            print("No se encontraron competiciones de natacion finalizadas en los ultimos 14 dias.")
            return 0
        failures = []
        for url in urls:
            try:
                row = snapshot(omega_url(url))
                status = store(row, supabase_url + "/rest/v1", key) if args.upsert else "solo diagnostico"
                print(f"{url}: {row['result_count']} resultados; {status}")
            except (OSError, ValueError, KeyError, ElementTree.ParseError, requests.RequestException) as exc:
                print(f"Error en {url}: {exc}", file=sys.stderr)
                failures.append(url)
        if failures:
            print(f"Fallaron {len(failures)} de {len(urls)} competiciones.", file=sys.stderr)
            return 1
        return 0
    except (OSError, ValueError, KeyError, ElementTree.ParseError, requests.RequestException) as exc:
        print(f"Error Omega: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
