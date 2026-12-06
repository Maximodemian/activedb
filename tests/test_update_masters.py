import importlib.util
import os
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch


def load_masters():
    modules = {
        "requests": types.ModuleType("requests"),
        "pdfplumber": types.ModuleType("pdfplumber"),
        "dotenv": types.ModuleType("dotenv"),
    }
    modules["dotenv"].load_dotenv = lambda: None
    modules["requests"].RequestException = type("RequestException", (Exception,), {})
    spec = importlib.util.spec_from_file_location("masters_under_test", Path(__file__).parent.parent / "update_masters.py")
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {**modules, spec.name: module}):
        spec.loader.exec_module(module)
    return module


masters = load_masters()


def make_table(course, value="30.00"):
    names = {
        "Freestyle": "Free",
        "Backstroke": "Back",
        "Breaststroke": "Breast",
        "Butterfly": "Fly",
        "IM": "IM",
    }
    rows = [["EVENT", *masters.EXPECTED_AGES]]
    for style, distance in sorted(masters.EXPECTED_EVENTS[course]):
        rows.append([f"{distance} {names[style]}", *([value] * len(masters.EXPECTED_AGES))])
    return rows


class Pdf:
    def __init__(self, page):
        self.pages = [page]

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class MastersTests(unittest.TestCase):
    def test_official_html_selects_latest_season_per_course_and_requires_both_genders(self):
        def section(course, year, gender, value):
            rows = make_table(course, value)
            table = "".join("<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>" for row in rows)
            return f"<h3>{year} USMS Nationals ({course}) - {gender}</h3><table>{table}</table>"

        html = "".join([
            section("SCY", 2026, "Women", "31.00"),
            section("SCY", 2026, "Men", "29.00"),
            section("SCY", 2027, "Women", "28.47"),
            section("SCY", 2027, "Men", "23.99"),
            section("LCM", 2026, "Women", "33.44"),
            section("LCM", 2026, "Men", "28.00"),
        ])
        rows = masters.parse_nqt_page(html)
        self.assertEqual({(r["curso"], r["season_year"]) for r in rows}, {("SCY", "2027"), ("LCM", "2026")})
        sample = [r for r in rows if r["curso"] == "SCY" and r["edad"] == "18-24"
                  and r["estilo"] == "Freestyle" and r["distancia_m"] == 50]
        self.assertEqual([(r["genero"], r["tiempo_s"]) for r in sample], [("F", 28.47), ("M", 23.99)])
        with self.assertRaisesRegex(ValueError, "Falta sección"):
            masters.parse_nqt_page(html.replace(section("SCY", 2027, "Men", "23.99"), ""))

    def test_gender_labels_are_words_not_substrings(self):
        self.assertEqual(masters.detect_gender_from_text("WOMEN"), "F")
        self.assertEqual(masters.detect_gender_from_text("MEN"), "M")
        self.assertEqual(masters.gender_order_from_text("MEN\nWOMEN"), ["M", "F"])
        self.assertIsNone(masters.gender_order_from_text("WOMEN"))

    def test_gender_is_taken_from_labels_not_relative_speed(self):
        page = types.SimpleNamespace(
            extract_text=lambda: "WOMEN\nMEN",
            extract_tables=lambda: [make_table("LCM", "25.00"), make_table("LCM", "30.00")],
        )
        with patch.object(masters.pdfplumber, "open", return_value=Pdf(page), create=True):
            rows = masters.parse_pdf(b"pdf", "LCM", "2025")
        free = [r for r in rows if r["edad"] == "18-24" and r["estilo"] == "Freestyle" and r["distancia_m"] == 50]
        self.assertEqual([(r["genero"], r["tiempo_s"]) for r in free], [("F", 25), ("M", 30)])

    def test_ambiguous_gender_fails_instead_of_guessing(self):
        page = types.SimpleNamespace(extract_text=lambda: "NQT", extract_tables=lambda: [make_table("SCY"), make_table("SCY")])
        with patch.object(masters.pdfplumber, "open", return_value=Pdf(page), create=True):
            with self.assertRaisesRegex(ValueError, "géneros ambiguos"):
                masters.parse_pdf(b"pdf", "SCY", "2026")

    def test_no_time_is_valid_but_missing_event_age_or_bad_time_fails(self):
        table = make_table("LCM")
        table[1][1] = "NO TIME"
        self.assertEqual(len(masters.parse_table_rows(table, "LCM", "2025", "F")), 220)
        for invalid in ("", "NaN", "1:99.00"):
            table[1][1] = invalid
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "tiempo inválido"):
                masters.parse_table_rows(table, "LCM", "2025", "F")
        table = make_table("LCM")
        table[0][1] = "19-24"
        with self.assertRaisesRegex(ValueError, "edad inesperados"):
            masters.parse_table_rows(table, "LCM", "2025", "F")
        table = make_table("LCM")[:-1]
        with self.assertRaisesRegex(ValueError, "faltan pruebas"):
            masters.parse_table_rows(table, "LCM", "2025", "F")

    def test_write_requires_explicit_mode_and_correct_project(self):
        with patch.object(sys, "argv", ["update_masters"]), self.assertRaises(SystemExit):
            masters.main()
        with patch.object(sys, "argv", ["update_masters", "--upsert"]), \
             patch.dict(masters.os.environ, {"SUPABASE_URL": "https://wrong.test",
                                             "SUPABASE_SERVICE_ROLE_KEY": "key"}), \
             patch.object(masters.requests, "get", create=True) as fetch:
            self.assertEqual(masters.main(), 1)
            fetch.assert_not_called()

    def test_upsert_is_one_rpc_and_rejects_bad_response(self):
        rows = [{"season_year": "2027", "tiempo_s": 28.47}]
        response = unittest.mock.Mock(status_code=200)
        response.json.return_value = {"processed": 1, "removed": 0}
        with patch.object(masters.requests, "post", return_value=response, create=True) as post, \
             patch.object(masters, "verify_nqt") as verify:
            self.assertEqual(masters.sync_nqt(rows, masters.SUITE_URL, "key")["processed"], 1)
            self.assertEqual(post.call_count, 1)
            self.assertEqual(post.call_args.kwargs["json"], {"p_rows": rows})
            verify.assert_called_once()
            response.json.return_value = {"processed": 0, "removed": 0}
            with self.assertRaisesRegex(ValueError, "Respuesta inesperada"):
                masters.sync_nqt(rows, masters.SUITE_URL, "key")

    def test_persisted_values_must_match_source(self):
        row = {"season_year": "2027", "curso": "SCY", "genero": "F", "edad": "18-24",
               "estilo": "Freestyle", "distancia_m": 50, "nivel": "NQT", "tiempo_s": 28.47}
        response = unittest.mock.Mock(status_code=200)
        response.json.return_value = [row]
        with patch.object(masters.requests, "get", return_value=response, create=True):
            masters.verify_nqt([row], masters.SUITE_URL, "key")
            response.json.return_value = [{**row, "tiempo_s": 28.48}]
            with self.assertRaisesRegex(ValueError, "no coinciden"):
                masters.verify_nqt([row], masters.SUITE_URL, "key")

    def test_historical_pdf_cannot_be_written(self):
        with patch.object(sys, "argv", ["update_masters", "--upsert", "--source", "pdf"]), \
             self.assertRaises(SystemExit):
            masters.main()

    @unittest.skipUnless(os.environ.get("USMS_TEST_REST_URL"), "PostgREST aislado no configurado")
    def test_isolated_rpc_repeats_corrects_removes_and_rolls_back(self):
        import requests
        url = os.environ["USMS_TEST_REST_URL"]
        self.assertTrue(url.startswith("http://127.0.0.1:"))
        key = os.environ["USMS_TEST_REST_TOKEN"]
        headers = {"Authorization": f"Bearer {key}", "Prefer": "return=representation"}
        rows = []
        for course, year in (("SCY", "2027"), ("LCM", "2026")):
            for gender in ("F", "M"):
                rows.extend(masters.parse_table_rows(make_table(course), course, year, gender))

        with patch.object(masters, "requests", requests):
            self.assertEqual(masters.sync_nqt(rows, url, key), {"processed": 910, "removed": 0})
            saved = requests.get(url + "/standards_usa", headers=headers,
                                 params={"select": "id,curso,genero,edad,estilo,distancia_m,tiempo_s"},
                                 timeout=10)
            saved.raise_for_status()
            before = saved.json()
            self.assertEqual(len(before), 910)
            self.assertEqual(masters.sync_nqt(rows, url, key), {"processed": 910, "removed": 0})
            repeated = requests.get(url + "/standards_usa", headers=headers, params={"select": "id"}, timeout=10)
            self.assertEqual({row["id"] for row in before}, {row["id"] for row in repeated.json()})

            changed = [dict(row) for row in rows[1:]]
            changed[0]["tiempo_s"] = 31
            self.assertEqual(masters.sync_nqt(changed, url, key), {"processed": 909, "removed": 1})
            updated = requests.get(url + "/standards_usa", headers=headers, params={"select": "id,tiempo_s"}, timeout=10)
            updated.raise_for_status()
            stable = updated.json()
            self.assertEqual(len(stable), 909)
            self.assertEqual(len({row["id"] for row in before} - {row["id"] for row in stable}), 1)

            invalid = [dict(row) for row in changed]
            invalid[0]["tiempo_s"] = 999
            with self.assertRaises(requests.HTTPError):
                masters.sync_nqt(invalid, url, key)
            after = requests.get(url + "/standards_usa", headers=headers, params={"select": "id,tiempo_s"}, timeout=10)
            after.raise_for_status()
            self.assertEqual(sorted(stable, key=lambda row: row["id"]),
                             sorted(after.json(), key=lambda row: row["id"]))

            collision = [{**row, "season_year": "2098", "ciclo": "2098"} for row in rows]
            external = requests.post(url + "/standards_usa", headers=headers, json=collision[0], timeout=10)
            external.raise_for_status()
            with self.assertRaises(requests.HTTPError):
                masters.sync_nqt(collision, url, key)
            after_collision = requests.get(url + "/standards_usa", headers=headers,
                                           params={"season_year": "eq.2098", "select": "id"}, timeout=10)
            after_collision.raise_for_status()
            self.assertEqual(len(after_collision.json()), 1)

    @unittest.skipUnless(os.environ.get("USMS_TEST_LIVE"), "Fuente oficial no configurada")
    def test_isolated_rpc_with_official_tables(self):
        import requests
        url = os.environ["USMS_TEST_REST_URL"]
        self.assertTrue(url.startswith("http://127.0.0.1:"))
        key = os.environ["USMS_TEST_REST_TOKEN"]
        with patch.object(masters, "requests", requests):
            page = requests.get(masters.NQT_PAGE, headers=masters.UA_HEADERS, timeout=60)
            page.raise_for_status()
            rows = masters.parse_nqt_page(page.text)
            self.assertGreater(len(rows), 700)
            first = masters.sync_nqt(rows, url, key)
            self.assertEqual(first["processed"], len(rows))
            second = masters.sync_nqt(rows, url, key)
            self.assertEqual(second, {"processed": len(rows), "removed": 0})


if __name__ == "__main__":
    unittest.main()
