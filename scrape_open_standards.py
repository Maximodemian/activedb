#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Open scraper (USA + CADDA) -> Supabase tables:
- public.standards_usa
- public.standards_cadda

Diseñado para correr en GitHub Actions / local.
Requiere Java si usás tabula-py (recomendado para PDFs con tablas).

USO (ejemplos):
  python scrape_open_standards.py --only-download
  python scrape_open_standards.py --run usa_2024_2028_age_group --upsert
  python scrape_open_standards.py --run usa_2024_2028_age_group --input-pdf /path/to/standards.pdf
  python scrape_open_standards.py --run cadda_minimas_2023_2024

ENV (para upsert):
  SUPABASE_URL=https://<project>.supabase.co
  SUPABASE_SERVICE_ROLE_KEY=... (o una key con permisos de insert/upsert)

Mejora v1.1:
  - Reporte final (qué hizo y qué no) con warnings.
  - Fallback para USA: si lattice no cumple la cobertura esperada, reintenta en modo stream.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

# --- Intentamos importar tabula-py (Java) ---
try:
    import tabula  # type: ignore
except Exception:
    tabula = None  # noqa

try:
    import pandas as pd  # type: ignore
except Exception as e:
    print("Falta pandas. Instalá requirements. Error:", e, file=sys.stderr)
    sys.exit(2)


# =========================
# Config de fuentes OPEN
# =========================
SOURCES: Dict[str, Dict[str, Any]] = {
    # USA Swimming Motivational Standards 2024-2028 (Age Group) – PDF oficial
    "usa_2024_2028_age_group": {
        "kind": "usa",
        "url": "https://websitedevsa.blob.core.windows.net/sitefinity/docs/default-source/timesdocuments/time-standards/2025/2028-motivational-standards-age-group.pdf",
        "season_year": "2024-2028",
        "standard_type": "AGE_GROUP",
        "ciclo": "2024-2028",
        "out_name": "usa_2024_2028_age_group.pdf",
    },
    # CADDA Marcas mínimas 2023/2024 – PDF oficial CADDA
    "cadda_minimas_2023_2024": {
        "kind": "cadda",
        "url": "https://cadda.org.ar/wp-content/uploads/2022/12/Marcas-Minimas-2023-y-2024.pdf",
        "anio": "2023/2024",
        "tipo_marca": "MINIMA",
        "target_meet": "NACIONAL",
        "curso": "SCM",
        "out_name": "cadda_marcas_minimas_2023_2024.pdf",
    },
}


# =========================
# Helpers normalización
# =========================
STYLE_MAP_USA = {
    "FR": "Freestyle",
    "FREE": "Freestyle",
    "BK": "Backstroke",
    "BACK": "Backstroke",
    "BR": "Breaststroke",
    "BREAST": "Breaststroke",
    "FL": "Butterfly",
    "FLY": "Butterfly",
    "IM": "IM",
    "MEDLEY": "IM",
}


def norm_course(x: str) -> str:
    s = (x or "").strip().upper()
    if s in ("SCY", "SCM", "LCM"):
        return s
    if s in ("MTS", "METROS", "25M", "PILETA 25", "PILETA 25M"):
        return "SCM"
    if s in ("50M", "PILETA 50", "PILETA 50M"):
        return "LCM"
    return s


_TIME_RE = re.compile(r"^\s*(?:(\d+)\s*:\s*)?(\d+)(?:[.,]\s*(\d{1,2}))?\s*$")


def parse_time_to_seconds(raw: Any) -> Optional[float]:
    """
    Convierte strings tipo:
      - 27.80
      - 1:08.79
      - 38"51  (CADDA a veces)
      - 36'00" (CADDA a veces)
    a segundos (float).
    """
    if raw is None:
        return None
    s = str(raw).strip()
    if not s or s in ("—", "-", "–"):
        return None

    s = s.replace("″", '"').replace("’", "'").replace("´", "'")
    if '"' in s and ":" not in s:
        s = s.replace('"', ".")
    if "'" in s and ":" not in s:
        s = s.replace("'", ".").replace('"', "")

    s = s.replace(",", ".")
    m = _TIME_RE.match(s)
    if not m:
        return None

    mm = int(m.group(1)) if m.group(1) else 0
    ss = int(m.group(2))
    cc = m.group(3)
    frac = int(cc) / (100 if len(cc) == 2 else 10) if cc else 0.0
    return mm * 60 + ss + frac


def http_get(url: str, out_path: Path) -> Tuple[Path, int]:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    out_path.write_bytes(r.content)
    return out_path, len(r.content)


# =========================
# Supabase REST upsert
# =========================
def sb_upsert(table: str, rows: List[Dict[str, Any]], on_conflict: str) -> Tuple[int, str]:
    url = os.getenv("SUPABASE_URL", "").rstrip("/")
    key = os.getenv("SUPABASE_SERVICE_ROLE_KEY", "")
    if not url or not key:
        raise RuntimeError("Faltan SUPABASE_URL / SUPABASE_SERVICE_ROLE_KEY en ENV.")

    endpoint = f"{url}/rest/v1/{table}?on_conflict={on_conflict}"
    headers = {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates",
    }
    r = requests.post(endpoint, headers=headers, data=json.dumps(rows), timeout=180)
    if r.status_code >= 300:
        raise RuntimeError(f"Upsert {table} falló: {r.status_code} {r.text[:800]}")
    # No todas las configs devuelven body con detalle; devolvemos status + texto truncado
    return r.status_code, (r.text[:200] if r.text else "")


# =========================
# Reporte por fuente
# =========================
@dataclass
class SourceReport:
    key: str
    kind: str
    url: str
    pdf_path: Path
    downloaded: bool = False
    pdf_bytes: int = 0
    parse_mode: str = ""
    parsed_rows: int = 0
    dedup_rows: int = 0
    upsert_attempted: bool = False
    upsert_table: str = ""
    upsert_rows: int = 0
    upsert_status: Optional[int] = None
    upsert_error: Optional[str] = None
    warnings: List[str] = field(default_factory=list)

    @property
    def status(self) -> str:
        if self.upsert_error:
            return "FAIL"
        if self.kind in ("usa", "cadda") and not self.parsed_rows:
            return "WARN"
        return "OK"


# =========================
# Parsers por fuente
# =========================
def require_tabula() -> None:
    if tabula is None:
        raise RuntimeError(
            "tabula-py no está disponible. Instalá requirements y asegurate de tener Java.\n"
            "Recomendado: pip install tabula-py && apt-get install default-jre (en Linux)."
        )


def _save_debug_tables(dfs: List["pd.DataFrame"], debug_dir: Path) -> None:
    debug_dir.mkdir(parents=True, exist_ok=True)
    for i, df in enumerate(dfs):
        try:
            df.to_csv(debug_dir / f"table_{i:03d}.csv", index=False)
        except Exception as exc:
            print(f"No se pudo guardar la tabla de depuración {i}: {exc}", file=sys.stderr)


def _parse_usa_from_dfs(dfs: List["pd.DataFrame"], meta: Dict[str, Any]) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    event_pattern = re.compile(r"^(\d+)\s+(FR|BK|BR|FL|FLY|IM)\s+(SCY|SCM|LCM)$", re.I)
    age_pattern = re.compile(r"\b(10\s*&\s*under|11\s*-\s*12|13\s*-\s*14|15\s*-\s*16|17\s*-\s*18)\s+(girls|boys)\b", re.I)
    time_pattern = re.compile(r"\b(?:\d{1,2}:)?\d{1,2}\.\d{2}\b")
    levels = ["B", "BB", "A", "AA", "AAA", "AAAA"]
    for df in dfs:
        if df is None or df.empty:
            continue
        ages: List[str] = []
        for _, r in df.iterrows():
            cells = ["" if pd.isna(x) else str(x).strip() for x in r.tolist()]
            headings = [(i, age, gender) for i, cell in enumerate(cells)
                        for age, gender in age_pattern.findall(cell)]
            if headings:
                groups = {re.sub(r"\s+", "", age.lower()) for _, age, _ in headings}
                genders = [gender.lower() for _, _, gender in headings]
                event_headers = [i for i, cell in enumerate(cells) if cell.lower() == "event"]
                if (len(groups) != 1 or genders != ["girls", "boys"] or len(event_headers) != 1
                        or not headings[0][0] < event_headers[0] < headings[1][0]):
                    raise ValueError("Encabezado USA de edad/género incompleto o ambiguo.")
                group = groups.pop()
                ages = ["10"] if group == "10&under" else group.split("-")
                continue
            events = [(i, event_pattern.fullmatch(cell)) for i, cell in enumerate(cells)]
            events = [(i, match) for i, match in events if match]
            if not events:
                continue
            if len(events) != 1 or not ages:
                raise ValueError("Prueba USA sin encabezado de edad/género válido.")
            event_index, match = events[0]
            sides = [
                ("F", levels, time_pattern.findall(" ".join(cells[:event_index]))),
                ("M", list(reversed(levels)), time_pattern.findall(" ".join(cells[event_index + 1:]))),
            ]
            for gender, order, times in sides:
                if len(times) != len(levels):
                    raise ValueError(f"Prueba USA {match.group(0)}: se esperaban seis tiempos para {gender}.")
                seconds = [parse_time_to_seconds(value) for value in times]
                if any(value is None or value <= 0 for value in seconds):
                    raise ValueError(f"Prueba USA {match.group(0)}: tiempo inválido.")
                ordered = all(a > b for a, b in zip(seconds, seconds[1:])) if gender == "F" else all(a < b for a, b in zip(seconds, seconds[1:]))
                if not ordered:
                    raise ValueError(f"Prueba USA {match.group(0)}: orden de niveles inesperado.")
                for age in ages:
                    for level, time_s in zip(order, seconds):
                        rows.append({
                            "ciclo": meta.get("ciclo"), "genero": gender, "edad": age,
                            "estilo": STYLE_MAP_USA[match.group(2).upper()],
                            "distancia_m": int(match.group(1)), "curso": match.group(3).upper(),
                            "nivel": level, "tiempo_s": time_s,
                            "season_year": meta.get("season_year"),
                            "standard_type": meta.get("standard_type"),
                        })
    return rows


def validate_usa_coverage(rows: List[Dict[str, Any]]) -> None:
    levels = {"B", "BB", "A", "AA", "AAA", "AAAA"}
    for gender in ("F", "M"):
        for age in map(str, range(10, 19)):
            for course in ("SCY", "SCM", "LCM"):
                group = [r for r in rows if r["genero"] == gender and r["edad"] == age and r["curso"] == course]
                events = {(r["distancia_m"], r["estilo"]) for r in group}
                distances = (50, 100) if age == "10" else (50, 100, 200)
                expected = {(distance, style) for distance in distances
                            for style in ("Freestyle", "Backstroke", "Breaststroke", "Butterfly")}
                expected.add((200, "Freestyle"))
                expected.add((200, "IM"))
                expected.add((500 if course == "SCY" else 400, "Freestyle"))
                if age != "10":
                    expected.update({(400, "IM"), (1000 if course == "SCY" else 800, "Freestyle"),
                                     (1650 if course == "SCY" else 1500, "Freestyle")})
                if age in ("10", "11", "12") and course != "LCM":
                    expected.add((100, "IM"))
                if events != expected:
                    raise ValueError(f"USA: cobertura incompleta o inesperada para {gender}, edad {age}, {course}: "
                                     f"faltan {sorted(expected - events)}; sobran {sorted(events - expected)}.")
                for event in expected:
                    event_levels = {r["nivel"] for r in group
                                    if (r["distancia_m"], r["estilo"]) == event}
                    if event_levels != levels:
                        raise ValueError(f"USA: niveles incompletos para {gender}, edad {age}, {course}, {event}.")


def parse_usa_pdf(pdf_path: Path, meta: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], str]:
    """
    Parser heurístico para USA Motivational Standards PDF.
    - Intenta primero lattice=True.
    - Si la cobertura es incompleta o inválida, reintenta con stream=True.
    Deja debug CSV en:
      out/debug/usa/lattice  y  out/debug/usa/stream
    """
    require_tabula()

    # 1) lattice
    dfs_lattice = tabula.read_pdf(str(pdf_path), pages="all", multiple_tables=True, lattice=True)
    _save_debug_tables(dfs_lattice, Path("out/debug/usa/lattice"))
    try:
        rows = _parse_usa_from_dfs(dfs_lattice, meta)
        validate_usa_coverage(rows)
        return rows, "lattice"
    except ValueError as exc:
        print(f"USA lattice incompleto: {exc}; se intentará stream.", file=sys.stderr)

    # 2) stream fallback
    dfs_stream = tabula.read_pdf(str(pdf_path), pages="all", multiple_tables=True, stream=True)
    _save_debug_tables(dfs_stream, Path("out/debug/usa/stream"))
    rows2 = _parse_usa_from_dfs(dfs_stream, meta)
    validate_usa_coverage(rows2)
    return rows2, "stream"


def parse_cadda_pdf(pdf_path: Path, meta: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Parser CADDA marcas mínimas PDF (tablas) con tabula.
    Guardamos debug CSV en out/debug/cadda
    """
    require_tabula()

    dfs = tabula.read_pdf(str(pdf_path), pages="all", multiple_tables=True, lattice=True)
    _save_debug_tables(dfs, Path("out/debug/cadda"))

    rows: List[Dict[str, Any]] = []
    cat_pat = re.compile(r"(INFANTIL|MENOR|CADETE|JUVENIL|JUNIOR|MAYORES|MASTER)", re.IGNORECASE)

    for df in dfs:
        if df is None or df.empty:
            continue
        cols = [str(c).strip() for c in df.columns]
        if not any(cat_pat.search(c) for c in cols):
            continue

        genero = None
        header_blob = " ".join(cols).upper()
        if "DAMAS" in header_blob:
            genero = "F"
        elif "VARONES" in header_blob or "CABALLEROS" in header_blob:
            genero = "M"

        for _, r in df.iterrows():
            cells = [str(x).strip() for x in r.tolist()]

            dist = None
            for c in cells:
                m = re.search(r"\b(\d{2,4})\b", c)
                if m:
                    dist = int(m.group(1))
                    break
            if not dist:
                continue

            estilo_raw = None
            for c in cells:
                cu = c.upper()
                if any(k in cu for k in ("LIBRE", "ESPALDA", "PECHO", "MARIP", "COMBINADO")):
                    estilo_raw = cu
                    break
            if not estilo_raw:
                continue

            estilo = estilo_raw
            if "MARIP" in estilo:
                estilo = "MARIPOSA"

            for ci, col in enumerate(cols):
                cat = str(col).strip().upper()
                if not cat_pat.search(cat):
                    continue
                val = cells[ci] if ci < len(cells) else None
                t = parse_time_to_seconds(val)
                if t is None:
                    continue

                rows.append(
                    {
                        "genero": genero,
                        "categoria": cat,
                        "estilo": estilo,
                        "distancia_m": dist,
                        "curso": norm_course(meta.get("curso", "SCM")),
                        "tipo_marca": meta.get("tipo_marca", "MINIMA"),
                        "tiempo_s": t,
                        "año": meta.get("anio"),
                        "target_meet": meta.get("target_meet"),
                    }
                )

    return rows


# =========================
# Utilidades
# =========================
def dedup(rows: List[Dict[str, Any]], key_fields: List[str]) -> List[Dict[str, Any]]:
    seen: Dict[Tuple[Any, ...], Dict[str, Any]] = {}
    out = []
    for r in rows:
        k = tuple((r.get(f) or "") for f in key_fields)
        if k in seen:
            if seen[k] != r:
                raise ValueError(f"Filas contradictorias para la misma identidad: {k}")
            continue
        seen[k] = r
        out.append(r)
    return out


def validate_rows(rows: List[Dict[str, Any]], key_fields: List[str]) -> Optional[str]:
    for index, row in enumerate(rows, start=1):
        missing = [field for field in key_fields if row.get(field) is None or str(row[field]).strip() == ""]
        if missing:
            return f"Fila {index}: faltan campos de identidad: {', '.join(missing)}"
        if row.get("genero") not in ("F", "M"):
            return f"Fila {index}: género no identificado."
        try:
            time_s = float(row.get("tiempo_s"))
        except (TypeError, ValueError):
            return f"Fila {index}: tiempo inválido."
        if not math.isfinite(time_s) or time_s <= 0:
            return f"Fila {index}: tiempo inválido."
    return None


def print_summary(
    reports: List[SourceReport],
    only_download: bool,
    upsert: bool,
    totals: Dict[str, int],
    out_json: Path,
    elapsed_s: float,
) -> None:
    print("\n" + "=" * 78)
    print("OPEN SCRAPER SUMMARY")
    print(f"UTC: {datetime.now(timezone.utc).isoformat()}")
    print(f"only_download={only_download}  upsert={upsert}  elapsed={elapsed_s:.2f}s")
    print("-" * 78)

    for rep in reports:
        status = "OK" if only_download and rep.downloaded and not rep.upsert_error else rep.status
        print(f"[{status}] {rep.key} ({rep.kind})")
        print(f"  url: {rep.url}")
        if rep.downloaded:
            kb = rep.pdf_bytes / 1024 if rep.pdf_bytes else 0
            print(f"  pdf: {rep.pdf_path}  ({kb:.1f} KB)")
        else:
            print("  pdf: (no descargado)")
        if rep.upsert_error:
            print(f"  error: {rep.upsert_error}")

        if not only_download:
            print(f"  parse: rows={rep.parsed_rows}  mode={rep.parse_mode or '-'}  dedup={rep.dedup_rows}")
            if rep.kind == "usa":
                print("  debug: out/debug/usa/(lattice|stream)")
            else:
                print("  debug: out/debug/cadda")

        if upsert:
            if rep.upsert_attempted:
                if rep.upsert_error:
                    print(f"  upsert: FAIL table={rep.upsert_table} rows={rep.upsert_rows} err={rep.upsert_error}")
                else:
                    print(f"  upsert: OK   table={rep.upsert_table} rows={rep.upsert_rows} status={rep.upsert_status}")
            else:
                print("  upsert: (skip)")

        if rep.warnings:
            for w in rep.warnings:
                print(f"  warn: {w}")

        print("")

    print("-" * 78)
    print(f"TOTAL USA rows (dedup):   {totals.get('usa', 0)}")
    print(f"TOTAL CADDA rows (dedup): {totals.get('cadda', 0)}")
    print(f"Dump JSON: {out_json}")
    print("Outputs esperados para artifacts: out/parsed_rows.json, out/debug/, out/pdfs/")
    print("=" * 78)

    # Señalización útil para CI
    warn_any = not only_download and any(r.status == "WARN" for r in reports)
    fail_any = any(r.status == "FAIL" for r in reports)
    if fail_any:
        print("NOTA: Hubo FAIL. Revisá errores arriba.")
    elif warn_any:
        print("NOTA: Hubo WARN (p.ej., filas=0). Revisá debug CSV para ajustar heurísticas.")


# =========================
# Main
# =========================
def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", choices=sorted(SOURCES.keys()), help="Fuente a correr (o todas si omitís)")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--only-download", action="store_true", help="Solo descarga PDFs (no parsea ni upsertea)")
    mode.add_argument("--upsert", action="store_true", help="Hace upsert a Supabase")
    ap.add_argument("--outdir", default="out/pdfs", help="Carpeta de descarga")
    ap.add_argument("--input-pdf", type=Path, help="Analizar un PDF local sin descargar ni escribir")
    args = ap.parse_args()

    if args.input_pdf and (not args.run or args.upsert or args.only_download):
        ap.error("--input-pdf requiere --run y no admite --upsert ni --only-download.")
    if args.upsert and args.run != "usa_2024_2028_age_group":
        print("FATAL: --upsert requiere seleccionar solo usa_2024_2028_age_group; "
              "la carga CADDA histórica está deshabilitada.", file=sys.stderr)
        return 1

    t0 = time.time()

    runs = [args.run] if args.run else list(SOURCES.keys())
    outdir = Path(args.outdir)
    all_rows_by_table: Dict[str, List[Dict[str, Any]]] = {"standards_usa": [], "standards_cadda": []}
    reports: List[SourceReport] = []

    for key in runs:
        src = SOURCES[key]
        pdf_path = args.input_pdf if args.input_pdf else outdir / src["out_name"]
        rep = SourceReport(key=key, kind=src["kind"],
                           url=str(pdf_path) if args.input_pdf else src["url"], pdf_path=pdf_path)

        print(f"\n==> {key}: {'analizando PDF local' if args.input_pdf else 'descargando'} {rep.url}")
        try:
            if args.input_pdf:
                if not pdf_path.is_file():
                    raise ValueError(f"No existe el PDF local: {pdf_path}")
                nbytes = pdf_path.stat().st_size
            else:
                _, nbytes = http_get(src["url"], pdf_path)
            rep.downloaded = True
            rep.pdf_bytes = nbytes
            print(f"OK -> {pdf_path}")
        except Exception as e:
            rep.upsert_error = f"download: {e}"
            rep.warnings.append("No se pudo descargar el PDF.")
            reports.append(rep)
            print(f"ERROR descargando {key}: {e}", file=sys.stderr)
            continue

        if args.only_download:
            reports.append(rep)
            continue

        try:
            if rep.kind == "usa":
                parsed, mode = parse_usa_pdf(pdf_path, src)
                rep.parse_mode = mode
                rep.parsed_rows = len(parsed)
                all_rows_by_table["standards_usa"].extend(parsed)
                if rep.parsed_rows == 0:
                    rep.warnings.append("USA devolvió 0 filas. Revisar out/debug/usa/* para ajustar el parser.")
                print(f"Parse USA: rows={len(parsed)} (debug CSV en out/debug/usa/{mode})")
            elif rep.kind == "cadda":
                parsed = parse_cadda_pdf(pdf_path, src)
                rep.parsed_rows = len(parsed)
                all_rows_by_table["standards_cadda"].extend(parsed)
                if rep.parsed_rows == 0:
                    rep.warnings.append("CADDA devolvió 0 filas. Revisar out/debug/cadda para ajustar el parser.")
                print(f"Parse CADDA: rows={len(parsed)} (debug CSV en out/debug/cadda)")
            else:
                raise RuntimeError(f"kind desconocido: {rep.kind}")
        except Exception as e:
            rep.upsert_error = f"parse: {e}"
            rep.warnings.append("Falló el parseo (ver error).")
            print(f"ERROR parseando {key}: {e}", file=sys.stderr)

        reports.append(rep)

    # Dedup simple en memoria (no reemplaza la UNIQUE de SQL)
    usa_key = ["standard_type", "season_year", "genero", "edad", "estilo", "distancia_m", "curso", "nivel"]
    cadda_key = ["genero", "categoria", "estilo", "distancia_m", "curso", "tipo_marca", "año", "target_meet"]
    usa_rows = dedup(all_rows_by_table["standards_usa"], usa_key)
    cadda_rows = dedup(all_rows_by_table["standards_cadda"], cadda_key)

    # Asignamos dedup por kind a los reports (hoy 1 a 1, pero soporta varios)
    for rep in reports:
        if rep.kind == "usa":
            rep.dedup_rows = len(usa_rows)
        elif rep.kind == "cadda":
            rep.dedup_rows = len(cadda_rows)

        if not args.only_download and not rep.upsert_error:
            rows = all_rows_by_table["standards_usa" if rep.kind == "usa" else "standards_cadda"]
            key_fields = usa_key if rep.kind == "usa" else cadda_key
            rep.upsert_error = validate_rows(rows, key_fields) if rows else "No se extrajeron filas."

    print(f"\nTOTAL USA rows (dedup): {len(usa_rows)}")
    print(f"TOTAL CADDA rows (dedup): {len(cadda_rows)}")

    # Upsert
    if args.upsert and not any(rep.upsert_error for rep in reports):
        for rep in reports:
            if rep.upsert_error:  # si ya falló download/parse
                continue

            if rep.kind == "usa":
                rows = usa_rows
                table = "standards_usa"
                on_conflict = "standard_type,season_year,genero,edad,estilo,distancia_m,curso,nivel"
            elif rep.kind == "cadda":
                rows = cadda_rows
                table = "standards_cadda"
                on_conflict = "genero,categoria,estilo,distancia_m,curso,tipo_marca,año,target_meet"
            else:
                continue

            if not rows:
                rep.warnings.append("No hay filas para upsert (skip).")
                continue

            rep.upsert_attempted = True
            rep.upsert_table = table
            rep.upsert_rows = len(rows)
            try:
                status, _ = sb_upsert(table, rows, on_conflict)
                rep.upsert_status = status
                print(f"Upsert OK: {table} rows={len(rows)} status={status}")
            except Exception as e:
                rep.upsert_error = str(e)
                print(f"ERROR upsert {table}: {e}", file=sys.stderr)
                break

    # Dump para inspección
    out_json = Path("out/parsed_rows.json")
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(
        json.dumps({"usa": usa_rows, "cadda": cadda_rows}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    print(f"\nDump JSON -> {out_json}")

    elapsed = time.time() - t0
    totals = {"usa": len(usa_rows), "cadda": len(cadda_rows)}
    print_summary(
        reports=reports,
        only_download=args.only_download,
        upsert=args.upsert,
        totals=totals,
        out_json=out_json,
        elapsed_s=elapsed,
    )

    if any(rep.upsert_error for rep in reports):
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
