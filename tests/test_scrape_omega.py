import importlib.util
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "omega_under_test", Path(__file__).parent.parent / "scrape_omega.py"
)
omega = importlib.util.module_from_spec(spec)
spec.loader.exec_module(omega)

XML = b"""<?xml version="1.0"?>
<LENEX version="3.0"><MEETS><MEET name="Meet" city="Beijing" nation="CHN" course="SCM">
  <SESSIONS><SESSION date="2026-12-06"><EVENTS>
    <EVENT eventid="1" gender="F" round="FIN">
      <SWIMSTYLE distance="50" relaycount="1" stroke="FREE"/>
    </EVENT>
    <EVENT eventid="2" gender="X" round="PRE">
      <SWIMSTYLE distance="50" relaycount="4" stroke="MEDLEY"/>
    </EVENT>
  </EVENTS></SESSION></SESSIONS>
  <CLUBS><CLUB name="Macau, China" code="MAC" nation="">
    <ATHLETES>
      <ATHLETE firstname="Kate" lastname="DOUGLASS" gender="F">
        <RESULTS><RESULT eventid="1" swimtime="00:00:22.57" place="1"/></RESULTS>
      </ATHLETE>
      <ATHLETE firstname="Other" lastname="ATHLETE" gender="F">
        <RESULTS><RESULT eventid="1" swimtime="00:00:22.01" status="DSQ"/></RESULTS>
      </ATHLETE>
    </ATHLETES>
    <RELAYS><RELAY gender="X" name="Macau, China"><RESULTS>
      <RESULT eventid="2" swimtime="00:01:38.07" place="3"/>
    </RESULTS></RELAY></RELAYS>
  </CLUB></CLUBS>
</MEET></MEETS></LENEX>"""


def reference(**changes):
    row = {
        "record_scope": "Mundial", "record_type": "Récord Mundial SC",
        "category": "Open", "pool_length": "SCM", "gender": "F",
        "stroke": "Libre", "distance": 50, "type_probe": "individual",
        "time_ms": 22650, "record_date": "2024-12-01",
    }
    row.update(changes)
    return row


class OmegaTests(unittest.TestCase):
    def test_individual_relay_and_disqualified_results(self):
        rows, skipped = omega.parse_lenex(XML, "https://www.omegatiming.com/test.xml")
        self.assertEqual(len(rows), 2)
        self.assertEqual(skipped, {"DSQ": 1})
        self.assertEqual((rows[0]["athlete_name"], rows[0]["athlete_representation"]),
                         ("Kate DOUGLASS", "MAC"))
        self.assertEqual((rows[0]["time_ms"], rows[0]["date"], rows[0]["round"]),
                         (22570, "2026-12-06", "FIN"))
        self.assertEqual((rows[1]["distance"], rows[1]["gender"], rows[1]["type_probe"]),
                         (200, "X", "relay"))

    def test_compare_screening_reports_improvements_ties_and_missing_references(self):
        rows, _ = omega.parse_lenex(XML, None)
        candidates, missing = omega.compare_references(rows, {"records": [reference()]})
        self.assertEqual(len(candidates), 1)
        self.assertEqual((candidates[0]["comparison"], candidates[0]["record_status"]),
                         ("mejora", "no_verificado"))
        self.assertEqual(candidates[0]["reference_record_date"], "2024-12-01")
        self.assertEqual(missing[0]["type_probe"], "relay")
        tied, _ = omega.compare_references(rows, {"records": [reference(time_ms=22570)]})
        self.assertEqual(tied[0]["comparison"], "iguala")
        slower, _ = omega.compare_references(rows, {"records": [reference(time_ms=22560)]})
        self.assertEqual(slower, [])

    def test_junior_reference_is_not_compared_as_open_and_duplicates_fail(self):
        rows, _ = omega.parse_lenex(XML, None)
        junior = reference(record_type="Récord Mundial Junior SC", time_ms=30000)
        candidates, _ = omega.compare_references(rows, {"records": [junior, reference()]})
        self.assertEqual(candidates[0]["reference_time_ms"], 22650)
        with self.assertRaisesRegex(ValueError, "duplicada"):
            omega.compare_references(rows, {"records": [reference(), reference()]})
        with self.assertRaisesRegex(ValueError, "no contiene"):
            omega.compare_references(rows, {"records": [junior]})

    def test_nonstandard_relay_cannot_match_four_swimmer_world_record(self):
        rows, _ = omega.parse_lenex(XML.replace(b'distance="50" relaycount="4"',
                                                b'distance="100" relaycount="2"'), None)
        relay_ref = reference(gender="X", stroke="Combinado", distance=200,
                              type_probe="relay", time_ms=100000)
        candidates, missing = omega.compare_references(rows, {"records": [relay_ref]})
        self.assertEqual(candidates, [])
        self.assertEqual(next(row for row in missing if row["type_probe"] == "relay")["relay_count"], 2)

    def test_invalid_result_and_event_metadata_fail_instead_of_partial_output(self):
        with self.assertRaisesRegex(ValueError, "Tiempo LENEX"):
            omega.parse_lenex(XML.replace(b"00:00:22.57", b"00:00:62.57"), None)
        with self.assertRaisesRegex(ValueError, "desconocido"):
            omega.parse_lenex(XML.replace(b'eventid="1" swimtime=', b'eventid="9" swimtime='), None)
        with self.assertRaisesRegex(ValueError, "Genero incompatible"):
            omega.parse_lenex(XML.replace(b'lastname="DOUGLASS" gender="F"', b'lastname="DOUGLASS" gender="M"'), None)

    def test_event_page_requires_one_omega_xml_link(self):
        page = b'<a href="/File/results.xml">RESULTS IN XML FORMAT</a>'
        with patch.object(omega, "download", side_effect=[
            (page, "https://www.omegatiming.com/event"),
            (XML, "https://www.omegatiming.com/File/results.xml"),
        ]) as download:
            data, url = omega.load_source("https://www.omegatiming.com/event")
        self.assertEqual(data, XML)
        self.assertEqual(download.call_count, 2)
        self.assertEqual(url, "https://www.omegatiming.com/File/results.xml")
        with patch.object(omega, "download", return_value=(page.replace(b"/File", b"https://other.test/File"),
                                                          "https://www.omegatiming.com/event")):
            with self.assertRaisesRegex(ValueError, "URL no admitida"):
                omega.load_source("https://www.omegatiming.com/event")

    def test_event_page_can_link_lenex_lef(self):
        page = b'<a href="/File/results.lef">LENEX RESULTS</a>'
        with patch.object(omega, "download", side_effect=[
            (page, "https://www.omegatiming.com/event"),
            (XML, "https://www.omegatiming.com/File/results.lef"),
        ]):
            self.assertEqual(omega.load_source("https://www.omegatiming.com/event")[0], XML)

    def test_local_cli_output_and_input_overwrite_protection(self):
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            source = folder / "meet.xml"
            baseline = folder / "reference.json"
            output = folder / "report.json"
            source.write_bytes(XML)
            baseline.write_text(json.dumps({"records": [reference()]}), encoding="utf-8")
            with redirect_stdout(StringIO()):
                self.assertEqual(omega.main(["--input-xml", str(source), "--reference", str(baseline),
                                             "--output", str(output)]), 0)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(report["stats"]["results"], 2)
            self.assertEqual(report["stats"]["candidates"], 1)
            with redirect_stderr(StringIO()):
                self.assertEqual(omega.main(["--input-xml", str(source), "--output", str(source)]), 1)
            self.assertEqual(source.read_bytes(), XML)


if __name__ == "__main__":
    unittest.main()
