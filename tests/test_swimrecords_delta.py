import importlib.util
import io
import json
import unittest
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("swimrecords_delta", Path(__file__).parent.parent / "swimrecords_delta.py")
delta = importlib.util.module_from_spec(spec)
spec.loader.exec_module(delta)


def record():
    return {"id": 240, "record_scope": "Nacional", "record_type": "Récord Absoluto",
            "category": "Mayores", "pool_length": "LCM", "gender": "F", "stroke": "Libre",
            "distance": 800, "type_probe": "individual", "time_ms": 489200}


def page(items, canonical="https://swimrecords.com.ar/records/pileta-larga/800-libre"):
    return (f'<link rel="canonical" href="{canonical}"><main class="seo-content"><ul>'
            + "".join(f"<li>{item}</li>" for item in items) + "</ul></main>").encode()


class SwimRecordsDeltaTests(unittest.TestCase):
    def test_selects_one_gender_and_reports_a_slower_candidate_as_a_difference(self):
        data = page(["Absolutos masculino: 07:55.78 — ALBA Lucas (ARG), 13/09/2026",
                     "Absolutos femenino: 08:22.01 — HEIN Agostina (SER), 16/04/2026",
                     "Juveniles femenino: 08:22.01 — HEIN Agostina (ARG), 16/04/2026"])
        row = record()
        candidate = delta.parse_candidate(data, row)
        self.assertEqual(candidate, {"time_clock": "08:22.01", "time_ms": 502010,
                                     "athlete_name": "HEIN Agostina", "club": "SER",
                                     "record_date": "2026-04-16"})
        result = delta.compare(row, candidate, delta.event_url(row))
        self.assertEqual(result["difference_ms_source_minus_suite"], 12810)
        self.assertFalse(result["writes"])

    def test_rejects_wrong_page_duplicate_and_invalid_values(self):
        item = "Absolutos femenino: 08:22.01 — HEIN Agostina (SER), 16/04/2026"
        for data in (page([item], canonical="https://swimrecords.com.ar/records/pileta-corta/800-libre"),
                     page([item, item]), page([]), page([item.replace("08:22.01", "08:99.01")]),
                     page([item.replace("16/04/2026", "31/02/2026")])):
            with self.subTest(data=data), self.assertRaises(ValueError):
                delta.parse_candidate(data, record())

    def test_only_compatible_individual_absolute_records_are_accepted(self):
        for changes in ({"record_type": "Récord de Categoría"}, {"type_probe": "relay"},
                        {"pool_length": "SCY"}, {"gender": "X"},
                        {"record_scope": "Argentina", "record_type": "Récord Argentino SC", "category": "Open"}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                delta.event_url({**record(), **changes})
        self.assertEqual(delta.event_url({**record(), "pool_length": "SCM"}),
                         "https://swimrecords.com.ar/records/pileta-corta/800-libre")

    def test_rejects_invalid_db_time(self):
        with self.assertRaises(ValueError):
            delta.compare({**record(), "time_ms": None}, {"time_ms": 502010}, "url")

    def test_stdin_must_contain_exactly_one_row_and_never_uses_credentials(self):
        item = "Absolutos femenino: 08:22.01 — HEIN Agostina (SER), 16/04/2026"
        with patch.object(delta.sys, "stdin", io.StringIO(json.dumps([record()]))), \
             patch.object(delta, "fetch_record") as database, \
             patch.object(delta, "fetch_page", return_value=page([item])) as source:
            self.assertEqual(delta.main(["--stdin-record"]), 0)
        database.assert_not_called()
        source.assert_called_once()
        with patch.object(delta.sys, "stdin", io.StringIO("[]")), \
             patch.object(delta, "fetch_page") as source:
            self.assertEqual(delta.main(["--stdin-record"]), 1)
            source.assert_not_called()

    def test_main_sends_no_supabase_secret_to_public_source_or_writes(self):
        item = "Absolutos femenino: 08:22.01 — HEIN Agostina (SER), 16/04/2026"
        with patch.dict(delta.os.environ, {"SUPABASE_URL": delta.SUITE_URL, "SUPABASE_SERVICE_ROLE_KEY": "secret"}), \
             patch.object(delta, "fetch_record", return_value=record()) as database, \
             patch.object(delta, "fetch_page", return_value=page([item])) as source:
            self.assertEqual(delta.main(["--record-id", "240"]), 0)
        database.assert_called_once_with(240, "secret")
        source.assert_called_once_with("https://swimrecords.com.ar/records/pileta-larga/800-libre")


if __name__ == "__main__":
    unittest.main()
