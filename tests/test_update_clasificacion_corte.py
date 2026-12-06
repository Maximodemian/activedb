import importlib.util
import sys
import unittest
from pathlib import Path
from unittest.mock import patch


spec = importlib.util.spec_from_file_location("cortes_under_test", Path(__file__).parent.parent / "update_clasificacion_corte.py")
cortes = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cortes)


class ClassificationTests(unittest.TestCase):
    def test_event_requires_a_known_individual_style_and_distance(self):
        self.assertEqual(cortes.normalize_event_wiki("Women's 100 m freestyle"), ("F", "100 LIBRE"))
        self.assertEqual(cortes.normalize_event_wiki("Men's 200 m individual medley"), ("M", "200 IM"))
        self.assertEqual(cortes.normalize_event_wiki("Women's 4 × 100 m freestyle relay"), ("F", None))
        self.assertEqual(cortes.normalize_event_wiki("Men's 100 m unknown"), ("M", None))

    def test_time_and_target_season_are_not_inferred_from_today(self):
        self.assertEqual(cortes.clean_time_generic("1:03.25 [a]"), 63.25)
        for value in ("1:99.00", "NaN", "-3"):
            self.assertIsNone(cortes.clean_time_generic(value))
        target = {"name": "JJOO Paris 2024", "pool": "LCM"}
        self.assertEqual(cortes.build_record(target, "F", "50 LIBRE", 24.7, "24.70")["temporada"], 2024)

    def test_http_failure_is_reported(self):
        response = unittest.mock.Mock()
        response.raise_for_status.side_effect = RuntimeError("HTTP 429")
        with patch.object(cortes.requests, "get", return_value=response), self.assertRaisesRegex(RuntimeError, "429"):
            cortes.process_international_targets()

    def test_lima_distinguishes_barranquilla_and_genders(self):
        tables = [
            [["FEMENINO", "PRUEBA", "MASCULINO"], ["", "Marca Referencia", ""],
             ["00:25.36", "50 LIBRE", "00:22.33"], ["", "50 ESPALDA", ""]],
            [["FEMENINO", "PRUEBA", "MASCULINO"], ["", "Marca Referencia", ""],
             ["00:28.67", "50 ESPALDA", "00:25.99"]],
        ]
        with patch.object(cortes, "SELECTIVE_EVENTS", {"50 LIBRE", "50 ESPALDA"}):
            rows = cortes.parse_cadda_selective_tables("lima-2027", tables)
        self.assertEqual(len(rows), 4)
        self.assertEqual([(r["genero"], r["prueba"], r["tiempo_s"], r["tipo_corte"]) for r in rows], [
            ("F", "50 LIBRE", 25.36, "Referencia CADDA"),
            ("M", "50 LIBRE", 22.33, "Referencia CADDA"),
            ("F", "50 ESPALDA", 28.67, "Referencia CADDA - cupo Barranquilla"),
            ("M", "50 ESPALDA", 25.99, "Referencia CADDA - cupo Barranquilla"),
        ])
        self.assertTrue(all(r["temporada"] == 2027 and r["piscina"] == "LCM" for r in rows))

    def test_budapest_preserves_gender_and_a_b_columns(self):
        tables = [[["Women", None, "", "Men", None], ["B\n(+3.5 % of A)", "A", "", "A", "B\n(+3.5 % of A)"],
                   ["25.73", "24.86", "50 Freestyle", "22.05", "22.82"]]]
        with patch.object(cortes, "SELECTIVE_EVENTS", {"50 LIBRE"}):
            rows = cortes.parse_cadda_selective_tables("budapest-2027", tables)
            self.assertEqual({(r["genero"], r["tipo_corte"]): r["tiempo_s"] for r in rows},
                             {("F", "Marca A"): 24.86, ("F", "Marca B"): 25.73,
                              ("M", "Marca A"): 22.05, ("M", "Marca B"): 22.82})
            tables[0][2][0], tables[0][2][1] = tables[0][2][1], tables[0][2][0]
            with self.assertRaisesRegex(ValueError, "invertidas"):
                cortes.parse_cadda_selective_tables("budapest-2027", tables)

    def test_selective_tables_fail_closed_for_missing_or_duplicate_marks(self):
        table = [["FEMENINO", "PRUEBA", "MASCULINO"], ["", "Marca Referencia", ""],
                 ["00:25.36", "50 LIBRE", "00:22.33"]]
        with patch.object(cortes, "SELECTIVE_EVENTS", {"50 LIBRE", "50 ESPALDA"}):
            with self.assertRaisesRegex(ValueError, "Falta una marca"):
                cortes.parse_cadda_selective_tables("lima-2027", [table])
        with patch.object(cortes, "SELECTIVE_EVENTS", {"50 LIBRE"}):
            with self.assertRaisesRegex(ValueError, "duplicada"):
                cortes.parse_cadda_selective_tables("lima-2027", [table, table])
            table[2][2] = ""
            with self.assertRaisesRegex(ValueError, "ausente o inválido"):
                cortes.parse_cadda_selective_tables("lima-2027", [table])

    def test_writes_are_disabled(self):
        with patch.object(sys, "argv", ["update_clasificacion_corte"]), patch.object(cortes.requests, "get") as request:
            self.assertEqual(cortes.main(), 1)
            request.assert_not_called()


if __name__ == "__main__":
    unittest.main()
