#!/usr/bin/env python3
"""Diagnostico de resultados LENEX publicados por Omega Timing, sin escritura en Supabase."""

import argparse
import json
import re
import sys
from collections import Counter
from datetime import date
from pathlib import Path
from urllib.parse import urljoin, urlparse
from xml.etree import ElementTree

import requests
from bs4 import BeautifulSoup


STROKES = {
    "FREE": "Libre",
    "BACK": "Espalda",
    "BREAST": "Pecho",
    "FLY": "Mariposa",
    "MEDLEY": "Combinado",
}
MAX_BYTES = 20 * 1024 * 1024
TIME_PATTERN = re.compile(r"^(\d+):(\d{2}):(\d{2})\.(\d{2})$")


def time_ms(value):
    match = TIME_PATTERN.fullmatch(value or "")
    if not match:
        raise ValueError(f"Tiempo LENEX invalido: {value!r}")
    hours, minutes, seconds, hundredths = map(int, match.groups())
    if minutes >= 60 or seconds >= 60:
        raise ValueError(f"Tiempo LENEX invalido: {value!r}")
    result = ((hours * 60 + minutes) * 60 + seconds) * 1000 + hundredths * 10
    if result <= 0:
        raise ValueError(f"Tiempo LENEX invalido: {value!r}")
    return result


def omega_url(url):
    parsed = urlparse(url)
    if (parsed.scheme != "https" or parsed.hostname not in {"www.omegatiming.com", "omegatiming.com"}
            or parsed.username or parsed.password or parsed.port not in (None, 443)):
        raise ValueError(f"URL no admitida de Omega Timing: {url}")
    return url


def download(url):
    current_url = omega_url(url)
    for _ in range(4):
        with requests.get(
            current_url,
            headers={"User-Agent": "MDV-Omega-Diagnostic/1.0"},
            timeout=(10, 40),
            allow_redirects=False,
            stream=True,
        ) as response:
            if response.is_redirect:
                current_url = omega_url(urljoin(current_url, response.headers["Location"]))
                continue
            response.raise_for_status()
            chunks = []
            size = 0
            for chunk in response.iter_content(chunk_size=65536):
                size += len(chunk)
                if size > MAX_BYTES:
                    raise ValueError("La respuesta de Omega supera el limite de 20 MiB.")
                chunks.append(chunk)
            return b"".join(chunks), current_url
    raise ValueError("Demasiadas redirecciones de Omega Timing.")


def load_source(url):
    content, resolved = download(url)
    if urlparse(resolved).path.lower().endswith((".xml", ".lef")):
        return content, resolved
    page = BeautifulSoup(content, "html.parser")
    links = [
        urljoin(resolved, link["href"])
        for link in page.find_all("a", href=True)
        if link.get_text(" ", strip=True).upper() in {"RESULTS IN XML FORMAT", "LENEX RESULTS"}
    ]
    if len(links) != 1 or not urlparse(links[0]).path.lower().endswith((".xml", ".lef")):
        raise ValueError("La pagina no ofrece exactamente un enlace de resultados LENEX.")
    content, resolved = download(omega_url(links[0]))
    if not urlparse(resolved).path.lower().endswith((".xml", ".lef")):
        raise ValueError("El enlace de resultados no apunta a un archivo LENEX.")
    return content, resolved


def parse_lenex(content, source):
    root = ElementTree.fromstring(content)
    if root.tag != "LENEX" or root.get("version") != "3.0":
        raise ValueError("Se esperaba un archivo LENEX 3.0.")
    meets = root.findall("./MEETS/MEET")
    if not meets:
        raise ValueError("El XML no contiene competiciones.")

    results = []
    skipped_status = Counter()
    for meet in meets:
        name, city, nation, course = (meet.get(key, "").strip() for key in ("name", "city", "nation", "course"))
        if not name or course not in {"SCM", "LCM", "SCY"}:
            raise ValueError("Competicion sin nombre o piscina reconocible.")
        events = {}
        for session in meet.findall("./SESSIONS/SESSION"):
            session_date = session.get("date", "")
            date.fromisoformat(session_date)
            for event in session.findall("./EVENTS/EVENT"):
                event_id = event.get("eventid", "")
                style = event.find("SWIMSTYLE")
                if not event_id or event_id in events or style is None:
                    raise ValueError(f"Evento ausente, duplicado o sin estilo: {event_id!r}")
                gender = event.get("gender", "")
                stroke = STROKES.get(style.get("stroke"))
                distance = int(style.get("distance", "0"))
                relay_count = int(style.get("relaycount", "0"))
                if gender not in {"F", "M", "X"} or not stroke or distance <= 0 or relay_count < 1:
                    raise ValueError(f"Datos invalidos en evento {event_id}.")
                events[event_id] = {
                    "gender": gender,
                    "stroke": stroke,
                    "distance": distance * relay_count,
                    "relay_count": relay_count,
                    "type_probe": "relay" if relay_count > 1 else "individual",
                    "round": event.get("round", ""),
                    "date": session_date,
                }
        if not events:
            raise ValueError(f"Competicion sin eventos: {name}")

        for club in meet.findall("./CLUBS/CLUB"):
            representation = (club.get("nation", "").strip() or
                              club.get("code", "").strip() or club.get("name", "").strip())
            participants = club.findall("./ATHLETES/ATHLETE") + club.findall("./RELAYS/RELAY")
            for participant in participants:
                is_relay = participant.tag == "RELAY"
                athlete = (participant.get("name", "").strip() if is_relay else
                           " ".join(filter(None, (participant.get("firstname", "").strip(),
                                                  participant.get("lastname", "").strip()))))
                for result in participant.findall("./RESULTS/RESULT"):
                    status = result.get("status", "").strip().upper()
                    if status and status != "OK":
                        skipped_status[status] += 1
                        continue
                    event_id = result.get("eventid", "")
                    event = events.get(event_id)
                    if not event or (event["type_probe"] == "relay") != is_relay:
                        raise ValueError(f"Resultado con evento desconocido o tipo incompatible: {event_id!r}")
                    if not athlete or not representation:
                        raise ValueError(f"Resultado sin participante o representacion: {event_id}")
                    participant_gender = participant.get("gender", "")
                    if participant_gender and participant_gender != event["gender"]:
                        raise ValueError(f"Genero incompatible en evento {event_id}.")
                    results.append({
                        "competition_name": name,
                        "city": city,
                        "country": nation,
                        "pool_length": course,
                        **event,
                        "event_id": event_id,
                        "athlete_name": athlete,
                        "athlete_representation": representation,
                        "time_ms": time_ms(result.get("swimtime")),
                        "time_clock": result.get("swimtime"),
                        "place": result.get("place", ""),
                        "source_url": source,
                    })
    if not results:
        raise ValueError("El XML no contiene resultados validos.")
    return results, dict(sorted(skipped_status.items()))


def record_key(row):
    return (row["pool_length"], row["gender"], row["stroke"], row["distance"], row["type_probe"])


def compare_references(results, document):
    if not isinstance(document, dict) or not isinstance(document.get("records"), list):
        raise ValueError("La referencia debe contener una lista 'records'.")
    references = {}
    for row in document["records"]:
        if not isinstance(row, dict):
            raise ValueError("La lista de referencias contiene un elemento invalido.")
        if row.get("record_scope") != "Mundial" or row.get("category") != "Open":
            continue
        expected_type = {"SCM": "Récord Mundial SC", "LCM": "Récord Mundial"}.get(row.get("pool_length"))
        if not expected_type or row.get("record_type") != expected_type:
            continue
        key = record_key(row)
        value = row.get("time_ms")
        if key in references or isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ValueError(f"Referencia duplicada o invalida: {key}")
        references[key] = row
    if not references:
        raise ValueError("La referencia no contiene marcas mundiales Open.")

    candidates = []
    missing = set()
    for result in results:
        key = record_key(result)
        reference = references.get(key)
        if reference is None or (result["type_probe"] == "relay" and result["relay_count"] != 4):
            missing.add((*key, result["relay_count"]))
        elif result["time_ms"] <= reference["time_ms"]:
            candidates.append({
                **result,
                "reference_time_ms": reference["time_ms"],
                "reference_record_date": reference.get("record_date"),
                "reference_source_url": reference.get("source_url"),
                "comparison": "iguala" if result["time_ms"] == reference["time_ms"] else "mejora",
                "record_status": "no_verificado",
            })
    candidates.sort(key=lambda row: (row["date"], row["event_id"], row["time_ms"], row["athlete_name"]))
    return candidates, [dict(zip(("pool_length", "gender", "stroke", "distance", "type_probe", "relay_count"), key))
                        for key in sorted(missing)]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--url", help="Pagina del evento o XML LENEX en omegatiming.com")
    source.add_argument("--input-xml", type=Path, help="Archivo LENEX local")
    parser.add_argument("--reference", type=Path, help="JSON de referencia con lista records")
    parser.add_argument("--output", type=Path, help="Guardar el diagnostico JSON")
    args = parser.parse_args(argv)
    try:
        if args.output and any(
            args.output.resolve() == path.resolve() for path in (args.input_xml, args.reference) if path
        ):
            raise ValueError("El archivo de salida no puede sobrescribir el XML ni la referencia.")
        if args.url:
            content, source_url = load_source(args.url)
        else:
            content = args.input_xml.read_bytes()
            if len(content) > MAX_BYTES:
                raise ValueError("El XML local supera el limite de 20 MiB.")
            source_url = None
        results, skipped = parse_lenex(content, source_url)
        report = {
            "source": source_url or str(args.input_xml),
            "stats": {"results": len(results), "excluded_status": skipped},
            "results": results,
        }
        if args.reference:
            reference = json.loads(args.reference.read_text(encoding="utf-8"))
            candidates, missing = compare_references(results, reference)
            report["reference"] = str(args.reference)
            report["stats"]["candidates"] = len(candidates)
            report["candidates"] = candidates
            report["events_without_reference"] = missing
        text = json.dumps(report, ensure_ascii=False, indent=2)
        if args.output:
            args.output.write_text(text + "\n", encoding="utf-8")
            print(json.dumps(report["stats"], ensure_ascii=False))
        else:
            print(text)
        return 0
    except (OSError, ValueError, KeyError, ElementTree.ParseError, requests.RequestException) as exc:
        print(f"Error en diagnostico Omega: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
