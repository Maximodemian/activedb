import sys
import argparse
import requests
import pdfplumber
import io
import re
import datetime
import pandas as pd
from bs4 import BeautifulSoup

# FUENTES INTERNACIONALES
INTERNATIONAL_TARGETS = [
    {
        "url": "https://en.wikipedia.org/wiki/Swimming_at_the_2024_Summer_Olympics_%E2%80%93_Qualification", 
        "name": "JJOO Paris 2024",
        "pool": "LCM"
    },
    {
        "url": "https://en.wikipedia.org/wiki/Swimming_at_the_2025_World_Aquatics_Championships", 
        "name": "Mundial Singapur 2025",
        "pool": "LCM"
    }
]

CADDA_LIMA_2027_URL = "https://cadda.org.ar/wp-content/uploads/2026/11/NORMAS-SELECTIVAS-JUEGOS-PANAMERICANOS-LIMA-2027.pdf"
CADDA_BUDAPEST_2027_URL = "https://cadda.org.ar/wp-content/uploads/2026/11/NORMAS-SELECTIVAS-CAMPEONATO-MUNDIAL-DE-NATACION-BUDAPEST-2027.pdf"


SELECTIVE_EVENTS = {
    "50 LIBRE", "100 LIBRE", "200 LIBRE", "400 LIBRE", "800 LIBRE", "1500 LIBRE",
    "50 ESPALDA", "100 ESPALDA", "200 ESPALDA",
    "50 PECHO", "100 PECHO", "200 PECHO",
    "50 MARIPOSA", "100 MARIPOSA", "200 MARIPOSA",
    "200 IM", "400 IM",
}
BARRANQUILLA_EVENTS = {"50 ESPALDA", "50 PECHO", "50 MARIPOSA"}
SELECTIVE_STYLES = {
    "LIBRE": "LIBRE", "FREESTYLE": "LIBRE", "ESPALDA": "ESPALDA",
    "BACKSTROKE": "ESPALDA", "PECHO": "PECHO", "BREASTSTROKE": "PECHO",
    "MARIPOSA": "MARIPOSA", "BUTTERFLY": "MARIPOSA",
    "COMBINADO": "IM", "INDIVIDUAL MEDLEY": "IM",
}


def parse_cadda_selective_tables(meet, tables):
    if meet not in ("lima-2027", "budapest-2027"):
        raise ValueError(f"Norma selectiva desconocida: {meet}")
    url = CADDA_LIMA_2027_URL if meet == "lima-2027" else CADDA_BUDAPEST_2027_URL
    title = "Juegos Panamericanos Lima 2027" if meet == "lima-2027" else "Mundial Budapest 2027"
    found = {}
    matched_tables = 0
    for table in tables:
        header = [[" ".join(str(cell or "").upper().split()) for cell in row] for row in table[:2]]
        if meet == "lima-2027":
            if len(header) < 2 or header[0] != ["FEMENINO", "PRUEBA", "MASCULINO"] or header[1] != ["", "MARCA REFERENCIA", ""]:
                continue
        elif len(header) < 2 or header[0] != ["WOMEN", "", "", "MEN", ""] or header[1] != ["B (+3.5 % OF A)", "A", "", "A", "B (+3.5 % OF A)"]:
            continue
        matched_tables += 1
        for row in table[2:]:
            expected_columns = 3 if meet == "lima-2027" else 5
            if len(row) != expected_columns:
                raise ValueError(f"Columnas inesperadas en {title}: {row}")
            match = re.fullmatch(r"(50|100|200|400|800|1500)\s+([A-Z ]+)", str(row[1 if meet == "lima-2027" else 2] or "").strip().upper())
            if not match or match.group(2) not in SELECTIVE_STYLES:
                raise ValueError(f"Prueba desconocida en {title}: {row}")
            event = f"{match.group(1)} {SELECTIVE_STYLES[match.group(2)]}"
            if event not in SELECTIVE_EVENTS:
                raise ValueError(f"Prueba inesperada en {title}: {event}")
            if meet == "lima-2027":
                values = [("F", "Referencia CADDA", row[0]), ("M", "Referencia CADDA", row[2])]
                if event in BARRANQUILLA_EVENTS:
                    if not row[0] and not row[2]:
                        continue
                    values = [(gender, "Referencia CADDA - cupo Barranquilla", value) for gender, _, value in values]
            else:
                values = [("F", "Marca B", row[0]), ("F", "Marca A", row[1]),
                          ("M", "Marca A", row[3]), ("M", "Marca B", row[4])]
            for gender, cut, value in values:
                seconds = clean_time_generic(value)
                if seconds is None:
                    raise ValueError(f"Tiempo ausente o inválido en {title}: {event} {gender} {cut}: {value}")
                key = (event, gender, cut)
                if key in found:
                    raise ValueError(f"Marca duplicada en {title}: {key}")
                found[key] = {
                    "nombre_evento": title, "tipo_corte": cut, "categoria": "OPEN",
                    "genero": gender, "prueba": event, "piscina": "LCM",
                    "tiempo_s": seconds, "tiempo_display": str(value).strip(),
                    "temporada": 2027, "source_url": url,
                }
    if not matched_tables:
        raise ValueError(f"No se encontró la tabla esperada en {title}")
    for event in SELECTIVE_EVENTS:
        for gender in ("F", "M"):
            cuts = (["Referencia CADDA - cupo Barranquilla"] if event in BARRANQUILLA_EVENTS else ["Referencia CADDA"]) if meet == "lima-2027" else ["Marca A", "Marca B"]
            for cut in cuts:
                if (event, gender, cut) not in found:
                    raise ValueError(f"Falta una marca en {title}: {event} {gender} {cut}")
            if meet == "budapest-2027" and found[(event, gender, "Marca A")]["tiempo_s"] >= found[(event, gender, "Marca B")]["tiempo_s"]:
                raise ValueError(f"Marcas A/B invertidas en {title}: {event} {gender}")
    return list(found.values())


def process_cadda_selective(meet):
    url = CADDA_LIMA_2027_URL if meet == "lima-2027" else CADDA_BUDAPEST_2027_URL
    response = requests.get(url, headers={"User-Agent": "MDV-CADDA-Diagnostic/1.0"}, timeout=30)
    response.raise_for_status()
    with pdfplumber.open(io.BytesIO(response.content)) as pdf:
        if not pdf.pages:
            raise ValueError("PDF CADDA sin páginas")
        text = " ".join(page.extract_text() or "" for page in pdf.pages[:2]).upper()
        if "2027" not in text or ("LIMA" if meet == "lima-2027" else "BUDAPEST") not in text:
            raise ValueError(f"El contenido del PDF no identifica el torneo {meet}")
        tables = [table for page in pdf.pages for table in page.extract_tables()]
    records = parse_cadda_selective_tables(meet, tables)
    print(f"{meet}: {len(records)} referencias extraídas; diagnóstico sin escritura.")
    for row in records:
        print(f"  {row['genero']} {row['prueba']}: {row['tipo_corte']} {row['tiempo_display']}")
    return records


# FUENTE NACIONAL
CADDA_BASE_URL = "https://cadda.org.ar/todas-las-novedades/"
FAKE_BROWSER_HEADER = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Accept-Language': 'en-US,en;q=0.9',
}

# ==============================================================================
# UTILIDADES
# ==============================================================================

def clean_time_generic(time_str):
    if pd.isna(time_str) or str(time_str).strip() == "": return None
    clean = re.sub(r'\[.*?\]', '', str(time_str))
    clean = re.sub(r'\(.*?\)', '', clean)
    clean = clean.replace("'", "").replace('"', '').replace(",", ".").strip()
    if not re.fullmatch(r"\d+(?::\d{1,2}){0,2}(?:\.\d{1,3})?", clean):
        return None
    parts = clean.split(":")
    if (len(parts) > 1 and float(parts[-1]) >= 60) or (len(parts) == 3 and int(parts[1]) >= 60):
        return None
    result = 0.0
    for part in parts:
        result = result * 60 + float(part)
    return result if result > 0 else None

def normalize_event_wiki(event_name):
    e = str(event_name).upper()
    gender = 'X'
    
    # 1. Intentar detectar género en el nombre del evento
    if re.search(r"\bMEN(?:'S)?\b", e): gender = 'M'
    if re.search(r"\bWOMEN(?:'S)?\b", e): gender = 'F'
    
    # 2. Extraer distancia y estilo
    if "RELAY" in e or re.search(r"\d\s*[X×]\s*\d", e):
        return gender, None
    dist = re.search(r'\b(50|100|200|400|800|1500)\s*(?:M|METRES?|METERS?)\b', e)
    if not dist:
        return gender, None
    distance = dist.group(1)

    style = None
    if "FREE" in e: style = "LIBRE"
    if "BACK" in e: style = "ESPALDA"
    if "BREAST" in e: style = "PECHO"
    if "BUTTER" in e or "FLY" in e: style = "MARIPOSA"
    if "MEDLEY" in e: style = "IM"
    
    return gender, f"{distance} {style}" if style else None

# ==============================================================================
# LÓGICA INTERNACIONAL (WIKIPEDIA)
# ==============================================================================

def process_international_targets():
    print("\n🌐 --- DIAGNÓSTICO INTERNACIONAL ---")
    
    for target in INTERNATIONAL_TARGETS:
        print(f"🌍 Scrapeando: {target['name']}...")
        response = requests.get(target['url'], headers=FAKE_BROWSER_HEADER, timeout=30)
        response.raise_for_status()
        tables = pd.read_html(io.StringIO(response.text))

        records = []
        
        for i, df in enumerate(tables):
            # Aplanar columnas
            clean_cols = []
            for col in df.columns:
                if isinstance(col, tuple):
                    parts = [str(c) for c in col if "Unnamed" not in str(c)]
                    clean_cols.append(" ".join(parts).upper())
                else:
                    clean_cols.append(str(col).upper())
            df.columns = clean_cols
            
            # Detectar columnas clave
            idx_event = -1
            idx_time = -1 
            idx_men_time = -1
            idx_women_time = -1
            
            for idx, col in enumerate(clean_cols):
                if any(k in col for k in ["EVENT", "PRUEBA", "DISTANCE"]): idx_event = idx
                
                is_time_col = any(k in col for k in ["OQT", "STANDARD", "TIME", "A CUT"])
                if "MEN" in col and "WOMEN" not in col and is_time_col: idx_men_time = idx
                if "WOMEN" in col and is_time_col: idx_women_time = idx
                if is_time_col and idx_men_time == -1 and idx_women_time == -1: idx_time = idx

            if idx_event == -1:
                continue

            # Iterar filas
            for index, row in df.iterrows():
                raw_event = str(row.iloc[idx_event]).upper()
                if not re.search(r'\d+', raw_event): continue 
                
                row_gender, prueba = normalize_event_wiki(raw_event)
                if prueba is None:
                    continue

                # Extracción Hombres (Columna explícita)
                if idx_men_time != -1:
                    sec = clean_time_generic(row.iloc[idx_men_time])
                    if sec: records.append(build_record(target, "M", prueba, sec, row.iloc[idx_men_time]))

                # Extracción Mujeres (Columna explícita)
                if idx_women_time != -1:
                    sec = clean_time_generic(row.iloc[idx_women_time])
                    if sec: records.append(build_record(target, "F", prueba, sec, row.iloc[idx_women_time]))
                
                # Extracción Genérica (Columna Time + Género inferido)
                if idx_time != -1 and idx_men_time == -1 and idx_women_time == -1:
                    if row_gender in ['M', 'F']:
                        val = row.iloc[idx_time]
                        sec = clean_time_generic(val)
                        if sec: records.append(build_record(target, row_gender, prueba, sec, val))

        if records:
            print(f"   📋 {target['name']}: {len(records)} candidatos sin escritura.")
        else:
            raise ValueError(f"{target['name']}: no se extrajeron marcas con género explícito")

def build_record(target, gender, prueba, seconds, display):
    return {
        "nombre_evento": target['name'],
        "tipo_corte": "Marca A / OQT",
        "categoria": "OPEN",
        "genero": gender,
        "prueba": prueba,
        "piscina": target['pool'],
        "tiempo_s": seconds,
        "tiempo_display": str(display),
        "temporada": int(re.search(r"\b20\d{2}\b", target['name']).group())
    }

# ==============================================================================
# LÓGICA NACIONAL (CADDA)
# ==============================================================================

def normalize_event_cadda(text):
    if not text: return None
    text = text.upper().replace("MTS", "").replace("METROS", "").replace(".", "").strip()
    text = text.replace("CROL", "LIBRE").replace("FREE", "LIBRE")
    text = text.replace("BACK", "ESPALDA")
    text = text.replace("BREAST", "PECHO")
    text = text.replace("FLY", "MARIPOSA")
    text = text.replace("COMBINADO", "IM").replace("MEDLEY", "IM")
    match = re.search(r'(\d+)\s+([A-Z]+)', text)
    if match:
        return f"{match.group(1)} {match.group(2)}"
    return None

def find_cadda_pdf():
    print(f"🕵️  Buscando reglamentos en: {CADDA_BASE_URL}")
    try:
        resp = requests.get(CADDA_BASE_URL, headers=FAKE_BROWSER_HEADER, timeout=30)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.content, 'html.parser')
        current_year = datetime.datetime.now().year
        next_year = current_year + 1
        
        for art in soup.find_all('article'):
            link_tag = art.find('a')
            if not link_tag: continue
            title = link_tag.get_text(strip=True).upper()
            if "REGLAMENTO" in title and "NACIONAL" in title:
                if str(current_year) in title or str(next_year) in title:
                    print(f"   🎯 Candidato: {title}")
                    post_resp = requests.get(link_tag.get('href'), headers=FAKE_BROWSER_HEADER, timeout=30)
                    post_resp.raise_for_status()
                    for pdf in BeautifulSoup(post_resp.content, 'html.parser').find_all('a', href=re.compile(r'\.pdf$', re.I)):
                        return pdf.get('href'), title
    except Exception as e:
        raise RuntimeError(f"Error buscando en CADDA: {e}") from e
    return None, None

def process_cadda_regulation():
    print("\n🇦🇷 --- INICIANDO ACTUALIZACIÓN CADDA ---")
    pdf_url, event_name = find_cadda_pdf()
    if not pdf_url:
        raise ValueError("No se encontraron reglamentos nacionales CADDA.")

    print(f"⬇️  Procesando: {event_name}")
    pool_length = "SCM" if "CORTA" in event_name else "LCM"
    records_to_insert = []
    
    try:
        resp = requests.get(pdf_url, headers=FAKE_BROWSER_HEADER, timeout=30)
        resp.raise_for_status()
        with pdfplumber.open(io.BytesIO(resp.content)) as pdf:
            for page in pdf.pages:
                tables = page.extract_tables()
                if not tables: continue
                for table in tables:
                    category_map = {}
                    for row in table:
                        row_text = [str(c).upper() for c in row if c]
                        if any(x in str(row_text) for x in ['CADETE', 'JUVENIL', 'MAYOR', 'OPEN', 'MENOR']):
                            for col_idx, cell in enumerate(row):
                                if cell:
                                    clean = cell.replace("\n", " ").upper().strip()
                                    if "PRUEBA" not in clean and "DISTANCIA" not in clean:
                                        category_map[col_idx] = clean
                            break
                    if not category_map: continue

                    for row in table:
                        if not row or len(row) < 1: continue
                        event = normalize_event_cadda(row[0])
                        if not event: continue
                        for col_idx, cat in category_map.items():
                            if col_idx < len(row):
                                sec = clean_time_generic(row[col_idx])
                                if sec:
                                    records_to_insert.append({
                                        "nombre_evento": event_name,
                                        "tipo_corte": "Marca Clasificatoria",
                                        "categoria": cat,
                                        "genero": 'X', 
                                        "prueba": event,
                                        "piscina": pool_length,
                                        "tiempo_s": sec,
                                        "tiempo_display": str(row[col_idx]).strip(),
                                        "temporada": datetime.datetime.now().year
                                    })
    except Exception as e:
        raise RuntimeError(f"Error PDF CADDA: {e}") from e

    if records_to_insert:
        raise ValueError(f"CADDA: {len(records_to_insert)} candidatos sin género confirmado; requieren revisión.")
    else:
        raise ValueError("PDF CADDA sin datos extraíbles.")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="Diagnosticar sin conectar a Supabase")
    parser.add_argument("--source", choices=("all", "international", "cadda", "lima-2027", "budapest-2027"), default="all")
    args = parser.parse_args()
    if not args.dry_run:
        print("FATAL: carga de cortes deshabilitada hasta validar fuentes y reemplazo transaccional.")
        return 1
    try:
        if args.source in ("lima-2027", "budapest-2027"):
            process_cadda_selective(args.source)
        if args.source in ("all", "international"):
            process_international_targets()
        if args.source in ("all", "cadda"):
            process_cadda_regulation()
    except Exception as e:
        print(f"❌ Diagnóstico de cortes: {e}")
        return 1
    return 0

if __name__ == "__main__":
    sys.exit(main())
