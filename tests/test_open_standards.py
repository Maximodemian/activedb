import importlib.util
import io
import sys
import types
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch


def load_scraper():
    spec = importlib.util.spec_from_file_location("open_under_test", Path(__file__).parent.parent / "scrape_open_standards.py")
    module = importlib.util.module_from_spec(spec)
    dependencies = {name: types.ModuleType(name) for name in ("requests", "tabula", "pandas")}
    dependencies["pandas"].isna = lambda value: value is None
    with patch.dict(sys.modules, {**dependencies, spec.name: module}):
        spec.loader.exec_module(module)
    return module


scraper = load_scraper()


def usa_row():
    return {"standard_type": "AGE_GROUP", "season_year": "2024-2028", "genero": "F",
            "edad": "11", "estilo": "Freestyle", "distancia_m": 100, "curso": "SCM",
            "nivel": "A", "tiempo_s": 70}


class OpenScraperTests(unittest.TestCase):
    def test_pdf_columns_map_each_gender_age_and_level(self):
        class Row(list):
            def tolist(self):
                return list(self)

        class Frame:
            empty = False

            def iterrows(self):
                yield 0, Row(["11-12 Girls", "Event", "11-12 Boys"])
                yield 1, Row(["1:22.49 * 1:16.59 * 1:10.69 * 1:07.79 * 1:04.89 * 1:01.89 *",
                              "100 FR SCM",
                              "59.19 * 1:02.09 * 1:04.89 * 1:07.69 * 1:13.29 * 1:18.99 *"])

        rows = scraper._parse_usa_from_dfs([Frame()], {"ciclo": "2024-2028", "season_year": "2024-2028",
                                                     "standard_type": "AGE_GROUP"})
        self.assertEqual(len(rows), 24)
        lookup = {(r["genero"], r["edad"], r["nivel"]): r["tiempo_s"] for r in rows}
        self.assertAlmostEqual(lookup["F", "11", "AAAA"], 61.89)
        self.assertAlmostEqual(lookup["F", "12", "B"], 82.49)
        self.assertAlmostEqual(lookup["M", "11", "AAAA"], 59.19)
        self.assertAlmostEqual(lookup["M", "12", "B"], 78.99)
        with self.assertRaises(ValueError):
            scraper.validate_usa_coverage(rows)

    def test_partial_or_ambiguous_pdf_rows_fail_closed(self):
        class Row(list):
            def tolist(self):
                return list(self)

        class Frame:
            empty = False

            def iterrows(self):
                yield 0, Row(["10 & under Girls", "Event", "10 & under Boys"])
                yield 1, Row(["39.79 35.99 32.09", "50 FR SCY", "27.49 28.69 29.89 31.09 34.59 38.19"])

        with self.assertRaisesRegex(ValueError, "seis tiempos"):
            scraper._parse_usa_from_dfs([Frame()], {})

    def test_swapped_gender_headings_are_rejected(self):
        class Row(list):
            def tolist(self):
                return list(self)

        class Frame:
            empty = False

            def iterrows(self):
                yield 0, Row(["11-12 Boys", "Event", "11-12 Girls"])

        with self.assertRaisesRegex(ValueError, "edad/género"):
            scraper._parse_usa_from_dfs([Frame()], {})

    def test_duplicate_identity_with_different_values_is_rejected(self):
        row = usa_row()
        key = ["standard_type", "season_year", "genero", "edad", "estilo",
               "distancia_m", "curso", "nivel"]
        self.assertEqual(scraper.dedup([row, dict(row)], key), [row])
        with self.assertRaisesRegex(ValueError, "contradictorias"):
            scraper.dedup([row, {**row, "tiempo_s": 71}], key)

    def test_download_only_summary_does_not_warn_about_unparsed_rows(self):
        report = scraper.SourceReport(key="usa", kind="usa", url="https://example.test",
                                      pdf_path=Path("test.pdf"), downloaded=True)
        output = io.StringIO()
        with redirect_stdout(output):
            scraper.print_summary([report], True, False, {}, Path("test.json"), 0)
        self.assertIn("[OK] usa", output.getvalue())
        self.assertNotIn("WARN", output.getvalue())

    def test_missing_event_fails_even_when_other_events_are_present(self):
        events_10 = [(distance, style) for style in
                     ("Freestyle", "Backstroke", "Breaststroke", "Butterfly")
                     for distance in (50, 100)] + [(200, "Freestyle"), (200, "IM")]
        events_older = events_10 + [(200, "Backstroke"), (200, "Breaststroke"),
                                    (200, "Butterfly"), (400, "IM")]
        rows = []
        for gender in ("F", "M"):
            for age in range(10, 19):
                for course in ("SCY", "SCM", "LCM"):
                    events = list(events_10 if age == 10 else events_older)
                    events.append((500 if course == "SCY" else 400, "Freestyle"))
                    if age > 10:
                        events.extend([(1000 if course == "SCY" else 800, "Freestyle"),
                                       (1650 if course == "SCY" else 1500, "Freestyle")])
                    if age <= 12 and course != "LCM":
                        events.append((100, "IM"))
                    for distance, style in events:
                        for level in ("B", "BB", "A", "AA", "AAA", "AAAA"):
                            rows.append({"genero": gender, "edad": str(age), "curso": course,
                                         "distancia_m": distance, "estilo": style, "nivel": level})
        scraper.validate_usa_coverage(rows)
        incomplete = [r for r in rows if not (
            r["genero"] == "F" and r["edad"] == "11" and r["curso"] == "SCM"
            and r["distancia_m"] == 200 and r["estilo"] == "Breaststroke")]
        with self.assertRaisesRegex(ValueError, "F, edad 11, SCM"):
            scraper.validate_usa_coverage(incomplete)

    def run_scraper(self, usa, upsert):
        with patch.object(sys, "argv", ["scraper", "--run", "usa_2024_2028_age_group", "--upsert"]), \
             patch.object(scraper, "http_get", return_value=(Path("test.pdf"), 100)), \
             patch.object(scraper, "parse_usa_pdf", return_value=(usa, "lattice")), \
             patch.object(scraper, "sb_upsert", side_effect=upsert) as save, \
             patch.object(Path, "mkdir"), patch.object(Path, "write_text"):
            result = scraper.main()
            return result, save.call_count

    def test_missing_identity_blocks_writes(self):
        bad = {**usa_row(), "genero": None, "edad": None}
        result, calls = self.run_scraper([bad], lambda *args: (201, ""))
        self.assertEqual(result, 1)
        self.assertEqual(calls, 0)

    def test_empty_source_blocks_writes(self):
        result, calls = self.run_scraper([], lambda *args: (201, ""))
        self.assertEqual(result, 1)
        self.assertEqual(calls, 0)

    def test_database_failure_returns_error_and_stops(self):
        def fail(*args):
            raise RuntimeError("database unavailable")
        result, calls = self.run_scraper([usa_row()], fail)
        self.assertEqual(result, 1)
        self.assertEqual(calls, 1)

    def test_usa_is_written_in_one_request(self):
        result, calls = self.run_scraper([usa_row()], lambda *args: (201, ""))
        self.assertEqual(result, 0)
        self.assertEqual(calls, 1)

    def test_writes_require_explicit_usa_source(self):
        for args in (["scraper", "--upsert"],
                     ["scraper", "--run", "cadda_minimas_2023_2024", "--upsert"]):
            with self.subTest(args=args), patch.object(sys, "argv", args), \
                 patch.object(scraper, "http_get") as fetch, patch.object(scraper, "sb_upsert") as save:
                self.assertEqual(scraper.main(), 1)
                fetch.assert_not_called()
                save.assert_not_called()

    def test_local_pdf_is_diagnostic_only_and_never_downloaded(self):
        args = ["scraper", "--run", "usa_2024_2028_age_group", "--input-pdf", "test.pdf"]
        with patch.object(sys, "argv", args), \
             patch.object(Path, "is_file", return_value=True), \
             patch.object(Path, "stat", return_value=types.SimpleNamespace(st_size=100)), \
             patch.object(scraper, "http_get") as fetch, \
             patch.object(scraper, "parse_usa_pdf", return_value=([usa_row()], "lattice")), \
             patch.object(scraper, "sb_upsert") as save, \
             patch.object(Path, "mkdir"), patch.object(Path, "write_text"):
            self.assertEqual(scraper.main(), 0)
            fetch.assert_not_called()
            save.assert_not_called()
        with patch.object(sys, "argv", args + ["--upsert"]), \
             patch.object(scraper, "http_get") as fetch, patch.object(scraper, "sb_upsert") as save:
            with self.assertRaises(SystemExit):
                scraper.main()
            fetch.assert_not_called()
            save.assert_not_called()


if __name__ == "__main__":
    unittest.main()
