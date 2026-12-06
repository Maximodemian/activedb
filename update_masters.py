
#!/usr/bin/env python3
"""Marcas clasificatorias USMS Masters por año y curso (SCY y LCM)."""

import os
import io
import re
import sys
import argparse
import json
from pathlib import Path
from typing import Dict, List, Optional

import requests
import pdfplumber
from bs4 import BeautifulSoup
from dotenv import load_dotenv

# ----------------------------
# Config
# ----------------------------
DEFAULT_PDF_SCY = "https://www-usms-hhgdctfafngha6hr.z01.azurefd.net/-/media/usms/pdfs/pool%20national%20championships/2026%20spring%20nationals/2026%20usms%20spring%20nationals%20nqts.pdf"
DEFAULT_PDF_LCM = "https://www-usms-hhgdctfafngha6hr.z01.azurefd.net/-/media/usms/pdfs/pool%20national%20championships/2025%20summer%20nationals/2025%20usms%20summer%20nationals%20nqts%20v1.pdf"
NQT_PAGE = "https://www.usms.org/events/national-championships/pool-national-championships/national-qualifying-times"
SUITE_URL = "https://kwobrcdhsoqfhwjykfsf.supabase.co"

load_dotenv()

# ----------------------------
# Helpers
# ----------------------------
UA_HEADERS = {
    "User-Agent": "MDV-USMS-NQT/1.0",
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9,es;q=0.8",
    "Connection": "keep-alive",
}

EXPECTED_AGES = ["18-24"] + [f"{age}-{age + 4}" for age in range(25, 85, 5)]
EXPECTED_EVENTS = {
    "SCY": {(style, distance) for style, distances in {
        "Freestyle": (50, 100, 200, 500, 1000, 1650),
        "Backstroke": (50, 100, 200), "Breaststroke": (50, 100, 200),
        "Butterfly": (50, 100, 200), "IM": (100, 200, 400),
    }.items() for distance in distances},
    "LCM": {(style, distance) for style, distances in {
        "Freestyle": (50, 100, 200, 400, 800, 1500),
        "Backstroke": (50, 100, 200), "Breaststroke": (50, 100, 200),
        "Butterfly": (50, 100, 200), "IM": (200, 400),
    }.items() for distance in distances},
}

def normalize_age(s: str) -> str:
    s = (s or "").strip().replace("–","-").replace("—","-")
    s = re.sub(r"\s+", "", s)  # "40 - 44" -> "40-44"
    return s

def clean_time(time_str: str) -> Optional[float]:
    if time_str is None:
        return None
    t = str(time_str).strip()
    if not t or t.upper() in ("NO","NO TIME","NT","—","-"):
        return None
    t = t.replace("*","").replace("+","").strip()
    if not re.fullmatch(r"\d+(?::\d{1,2}){0,2}(?:\.\d{1,3})?", t):
        return None
    parts = t.split(":")
    if len(parts) > 1 and float(parts[-1]) >= 60:
        return None
    if len(parts) == 3 and int(parts[1]) >= 60:
        return None
    result = 0.0
    for part in parts:
        result = result * 60 + float(part)
    return result

def detect_gender_from_text(page_text_upper: str) -> Optional[str]:
    """Return 'F' if page is clearly Women, 'M' if clearly Men, else None."""
    if not page_text_upper:
        return None
    has_w = bool(re.search(r"\bWOMEN\b", page_text_upper))
    has_m = bool(re.search(r"\bMEN\b", page_text_upper))
    if has_w and not has_m:
        return "F"
    if has_m and not has_w:
        return "M"
    return None

def gender_order_from_text(page_text_upper: str) -> Optional[List[str]]:
    """Map table order only when the page has one explicit label per gender."""
    if not page_text_upper:
        return None
    labels = re.findall(r"\b(WOMEN|MEN)\b", page_text_upper)
    if len(labels) != 2 or set(labels) != {"WOMEN", "MEN"}:
        return None
    return ["F" if label == "WOMEN" else "M" for label in labels]

def parse_table_rows(table: List[List[str]], curso: str, season_year: str, genero: str) -> List[dict]:
    out: List[dict] = []
    header_idx = -1
    age_groups: List[str] = []
    # find header row with age groups
    for idx_row, row in enumerate(table):
        row_str = " ".join([str(c) for c in row if c])
        if (row and str(row[0]).strip().upper() == "EVENT") or "18-24" in row_str or "18 - 24" in row_str:
            header_idx = idx_row
            age_groups = [normalize_age(str(c)) for c in row]
            break

    if header_idx == -1:
        return out
    if age_groups[1:] != EXPECTED_AGES:
        raise ValueError(f"{curso}/{genero}: encabezados de edad inesperados: {age_groups[1:]}")
    found_events = set()

    for row in table[header_idx+1:]:
        if not row:
            continue
        # normalize to strings
        row = [("" if c is None else str(c).replace("\n"," ").strip()) for c in row]
        if len(row) < 2:
            continue

        event_name = row[0]
        if not event_name:
            continue
        up = event_name.upper()
        if "RELAY" in up:
            continue

        # Expect: "50 Free", "100 Back", etc.
        parts = event_name.split()
        if not parts or not parts[0].isdigit():
            continue

        distancia = int(parts[0])
        estilo_raw = " ".join(parts[1:]).upper()

        # Canonical style names in DB (match TS normStyle output):
        #   Freestyle / Backstroke / Breaststroke / Butterfly / IM
        estilo = None
        if "FREE" in estilo_raw:
            estilo = "Freestyle"
        elif "BACK" in estilo_raw:
            estilo = "Backstroke"
        elif "BREAST" in estilo_raw:
            estilo = "Breaststroke"
        elif "FLY" in estilo_raw:
            estilo = "Butterfly"
        elif "IM" in estilo_raw:
            estilo = "IM"
        else:
            raise ValueError(f"{curso}/{genero}: estilo desconocido: {event_name}")
        event = (estilo, distancia)
        if event not in EXPECTED_EVENTS[curso] or event in found_events:
            raise ValueError(f"{curso}/{genero}: prueba inesperada o duplicada: {event_name}")
        found_events.add(event)
        if len(row) != len(age_groups):
            raise ValueError(f"{curso}/{genero}: columnas incompletas en {event_name}")
        for col_idx in range(1, len(age_groups)):
            age_range = age_groups[col_idx]
            if row[col_idx].upper() in ("NO TIME", "NT", "—", "-"):
                continue
            t_seg = clean_time(row[col_idx])
            if t_seg is None or t_seg <= 0:
                raise ValueError(f"{curso}/{genero}: tiempo inválido en {event_name}, {age_range}")

            out.append({
                "ciclo": season_year,              # keep consistent (Masters)
                "genero": genero,                  # 'M' / 'F'
                "edad": normalize_age(age_range),
                "estilo": estilo,
                "distancia_m": distancia,
                "curso": curso,                    # 'SCY' / 'LCM'
                "nivel": "NQT",
                "tiempo_s": t_seg,
                "standard_type": "MASTERS",
                "season_year": season_year
            })
    if found_events != EXPECTED_EVENTS[curso]:
        raise ValueError(f"{curso}/{genero}: faltan pruebas: {sorted(EXPECTED_EVENTS[curso] - found_events)}")
    return out

def parse_pdf(pdf_bytes: bytes, curso: str, season_year: str) -> List[dict]:
    rows: List[dict] = []
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        print(f"   📄 Analizando PDF ({curso}, season_year={season_year}) pages={len(pdf.pages)}")
        for pageno, page in enumerate(pdf.pages, start=1):
            page_text = page.extract_text() or ""
            page_text_upper = page_text.upper()

            tables = page.extract_tables() or []
            if not tables:
                continue

            # Determine mapping of table index -> gender
            table_gender: Dict[int, str] = {}

            if len(tables) == 1:
                g = detect_gender_from_text(page_text_upper) or "X"
                table_gender[0] = g
            elif len(tables) == 2:
                order = gender_order_from_text(page_text_upper)
                if not order:
                    raise ValueError(f"{curso}: géneros ambiguos en página {pageno}")
                table_gender[0], table_gender[1] = order
            else:
                raise ValueError(f"{curso}: cantidad inesperada de tablas en página {pageno}")

            for i, table in enumerate(tables):
                genero = table_gender.get(i, "X")
                if genero not in ("M","F"):
                    # If header says WOMEN or MEN clearly, use it; else skip unknown
                    g = detect_gender_from_text(page_text_upper)
                    if g in ("M","F"):
                        genero = g
                    else:
                        raise ValueError(f"{curso}: género ambiguo en página {pageno}")

                parsed = parse_table_rows(table, curso=curso, season_year=season_year, genero=genero)
                if parsed:
                    rows.extend(parsed)
    return rows

def fetch_pdf(url: str) -> bytes:
    r = requests.get(url, headers=UA_HEADERS, timeout=60)
    r.raise_for_status()
    return r.content

def parse_nqt_page(html: str) -> List[dict]:
    soup = BeautifulSoup(html, "html.parser")
    title_re = re.compile(
        r"\b(20\d{2})\b.*?\bUSMS\b.*?\bNATIONAL(?:S|\s+CHAMPIONSHIP)?\b"
        r".*?\b(SCY|LCM)\b.*?\b(WOMEN|MEN)\b", re.I
    )
    headings = soup.find_all(["h1", "h2", "h3", "h4", "h5", "h6"])
    sections = {}
    for heading in headings:
        match = title_re.search(heading.get_text(" ", strip=True))
        if not match:
            continue
        year, course, label = match.groups()
        course = course.upper()
        gender = "F" if label.upper() == "WOMEN" else "M"
        key = (course, year, gender)
        if key in sections:
            raise ValueError(f"Sección USMS duplicada: {key}")
        table = heading.find_next(
            lambda tag: tag.name == "table" or (
                tag.name in ("h1", "h2", "h3", "h4", "h5", "h6")
                and title_re.search(tag.get_text(" ", strip=True))
            )
        )
        if table is None or table.name != "table":
            raise ValueError(f"USMS sin tabla para {key}")
        grid = [
            [cell.get_text(" ", strip=True) for cell in row.find_all(["th", "td"], recursive=False)]
            for row in table.find_all("tr")
        ]
        sections[key] = grid

    all_rows = []
    for course in ("SCY", "LCM"):
        years = [year for found_course, year, _ in sections if found_course == course]
        if not years:
            raise ValueError(f"No hay secciones USMS {course}")
        year = max(years)
        for gender in ("F", "M"):
            key = (course, year, gender)
            if key not in sections:
                raise ValueError(f"Falta sección USMS {key}")
            rows = parse_table_rows(sections[key], course, year, gender)
            if not rows:
                raise ValueError(f"No hay marcas USMS {key}")
            all_rows.extend(rows)
    return all_rows

def summarize(rows: List[dict]) -> str:
    by = {}
    for r in rows:
        key = (r["curso"], r["genero"])
        by[key] = by.get(key, 0) + 1
    lines = []
    for (curso, genero), n in sorted(by.items()):
        lines.append(f"{curso}/{genero}={n}")
    return ", ".join(lines)

def sync_nqt(rows: List[dict], rest_url: str, key: str) -> dict:
    response = requests.post(
        rest_url.rstrip("/") + "/rpc/sync_usms_nqt_v1",
        headers={"apikey": key, "Authorization": f"Bearer {key}"},
        json={"p_rows": rows}, timeout=(10, 90), allow_redirects=False,
    )
    response.raise_for_status()
    if response.status_code != 200:
        raise ValueError(f"Respuesta inesperada de Supabase: HTTP {response.status_code}")
    result = response.json()
    if (not isinstance(result, dict) or result.get("processed") != len(rows)
            or not isinstance(result.get("removed"), int) or result["removed"] < 0):
        raise ValueError("Respuesta inesperada de sincronización USMS.")
    verify_nqt(rows, rest_url, key)
    return result

def verify_nqt(rows: List[dict], rest_url: str, key: str) -> None:
    fields = ("season_year", "curso", "genero", "edad", "estilo", "distancia_m", "nivel", "tiempo_s")
    for course, year in sorted({(row["curso"], row["season_year"]) for row in rows}):
        response = requests.get(
            rest_url.rstrip("/") + "/standards_usa",
            headers={"apikey": key, "Authorization": f"Bearer {key}"},
            params={"select": ",".join(fields), "standard_type": "eq.MASTERS", "nivel": "eq.NQT",
                    "curso": "eq." + course, "season_year": "eq." + year, "limit": 1000},
            timeout=(10, 40), allow_redirects=False,
        )
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError(f"Respuesta inesperada al verificar USMS: HTTP {response.status_code}")
        data = response.json()
        if not isinstance(data, list):
            raise ValueError("Respuesta inesperada al verificar USMS.")
        expected = {tuple(row[field] for field in fields) for row in rows
                    if row["curso"] == course and row["season_year"] == year}
        actual = {tuple(row[field] for field in fields) for row in data}
        if not expected.issubset(actual):
            raise ValueError(f"Las marcas persistidas no coinciden con USMS para {course}/{year}.")

def main():
    errors = 0
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true", help="Analizar sin conectar a Supabase")
    mode.add_argument("--upsert", action="store_true", help="Sincronizar las tablas HTML oficiales")
    parser.add_argument("--source", choices=("html", "pdf"), default="html",
                        help="Fuente oficial actual o PDFs históricos configurados")
    parser.add_argument("--output", type=Path, help="Guardar las marcas extraídas para inspección")
    args = parser.parse_args()
    if args.upsert and (args.source != "html" or args.output):
        parser.error("--upsert solo admite la fuente HTML y no admite --output")
    url = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
    key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "").strip()
    if args.upsert and (url != SUITE_URL or not key):
        print("FATAL: se requieren credenciales de servicio del proyecto Suite.")
        return 1
    print("🦈 USMS Masters NQT: SCY y LCM")
    if args.source == "html":
        try:
            response = requests.get(NQT_PAGE, headers=UA_HEADERS, timeout=60)
            response.raise_for_status()
            all_rows = parse_nqt_page(response.text)
            if report_preview(all_rows, args.output):
                return 1
            if args.upsert:
                result = sync_nqt(all_rows, url + "/rest/v1", key)
                print(f"USMS sincronizado: {result['processed']} marcas, {result['removed']} retiradas.")
            return 0
        except (requests.RequestException, OSError, ValueError, KeyError) as e:
            print(f"❌ USMS HTML: {e}")
            return 1

    pdf_scy = os.environ.get("PDF_URL_SCY") or DEFAULT_PDF_SCY
    pdf_lcm = os.environ.get("PDF_URL_LCM") or DEFAULT_PDF_LCM
    # Allow explicit season years; else infer from URL path (first 4-digit year found)
    season_scy = os.environ.get("SEASON_YEAR_SCY") or (re.search(r"(20\d{2})", pdf_scy) or [None])[0]
    season_lcm = os.environ.get("SEASON_YEAR_LCM") or (re.search(r"(20\d{2})", pdf_lcm) or [None])[0]
    if not season_scy or not season_lcm or not re.fullmatch(r"20\d{2}", season_scy) or not re.fullmatch(r"20\d{2}", season_lcm):
        print("FATAL: no se pudo identificar la temporada de ambos PDFs.")
        return 1

    print(f"   SCY PDF: {pdf_scy}")
    print(f"   LCM PDF: {pdf_lcm}")

    all_rows: List[dict] = []
    try:
        scy_bytes = fetch_pdf(pdf_scy)
        scy_rows = parse_pdf(scy_bytes, curso="SCY", season_year=season_scy)
        all_rows.extend(scy_rows)
        print(f"   ✅ SCY extracted={len(scy_rows)} | {summarize(scy_rows)}")
    except Exception as e:
        errors += 1
        print(f"❌ SCY scrape failed: {e}")

    try:
        lcm_bytes = fetch_pdf(pdf_lcm)
        lcm_rows = parse_pdf(lcm_bytes, curso="LCM", season_year=season_lcm)
        all_rows.extend(lcm_rows)
        print(f"   ✅ LCM extracted={len(lcm_rows)} | {summarize(lcm_rows)}")
    except Exception as e:
        errors += 1
        print(f"❌ LCM scrape failed: {e}")

    if errors or not all_rows:
        msg = "FAILURE: falló una fuente o no se extrajeron filas."
        print(msg)
        return 1

    return report_preview(all_rows, args.output)

def report_preview(all_rows: List[dict], output: Optional[Path] = None) -> int:
    for curso in ("SCY","LCM"):
        has_m = any(r["curso"] == curso and r["genero"] == "M" for r in all_rows)
        has_f = any(r["curso"] == curso and r["genero"] == "F" for r in all_rows)
        if not (has_m and has_f):
            msg = f"FAILURE: Missing gender in {curso}: has_m={has_m} has_f={has_f}"
            print(msg)
            return 1

    identities = [(r["curso"], r["genero"], r["edad"], r["estilo"], r["distancia_m"]) for r in all_rows]
    if len(set(identities)) != len(identities):
        print("FAILURE: filas Masters duplicadas.")
        return 1
    seasons = sorted({(r["curso"], r["season_year"]) for r in all_rows})
    print(f"Temporadas: {seasons}")
    print(f"Marcas analizadas: {summarize(all_rows)}")
    if output:
        output.write_text(json.dumps(all_rows, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"Resultados: {output}")
    return 0

if __name__ == "__main__":
    sys.exit(main())
