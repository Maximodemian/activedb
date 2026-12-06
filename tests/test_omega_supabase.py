import os
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
from io import StringIO
from unittest.mock import Mock, patch

import omega_supabase as omega
from test_scrape_omega import XML


INDEX = b"""
<h2 class="title-red">2026</h2><div class="block-table">
<div class="row"><p class="sport swimming">Swimming</p>
 <p class="date">December 1<sup>st</sup> to 6<sup>th</sup> 2026 <span>-</span> Beijing</p>
 <h3 class="detail"><a href="/2026/beijing-live-results">Beijing</a></h3></div>
<div class="row"><p class="sport">Multiple sports</p>
 <p class="date">November 29<sup>th</sup> to December 5<sup>th</sup> 2026 <span>-</span> City</p>
 <h3 class="detail"><ul>
  <li class="diving"><a href="/diving">Diving</a></li>
  <li class="swimming"><a href="/swimming">Swimming</a></li>
 </ul></h3></div>
<div class="row"><p class="sport swimming">Swimming</p>
 <p class="date">December 7<sup>th</sup> to 9<sup>th</sup> 2026 <span>-</span> Future</p>
 <h3 class="detail"><a href="/future">Future</a></h3></div>
<div class="row"><p class="sport diving">Diving</p>
 <h3 class="detail"><a href="/diving">Diving</a></h3></div>
</div>
"""


class OmegaSupabaseTests(unittest.TestCase):
    def test_discovers_finished_swimming_events_including_multisport(self):
        found = omega.discover_year(INDEX, omega.INDEX + "2026", 2026, date(2026, 12, 6), 14)
        self.assertEqual(found, [
            "https://www.omegatiming.com/2026/beijing-live-results",
            "https://www.omegatiming.com/swimming",
        ])
        self.assertEqual(omega.event_end_date("March 12th - City", 2026), date(2026, 3, 12))
        self.assertEqual(omega.event_end_date("December 28th2025 to January 4th 2026 - City", 2025),
                         date(2026, 1, 4))

    def test_discovery_rejects_bad_structure_or_unknown_date(self):
        with self.assertRaisesRegex(ValueError, "ano esperado"):
            omega.discover_year(INDEX, omega.INDEX + "2025", 2025, date(2025, 12, 6), 14)
        with self.assertRaisesRegex(ValueError, "Fecha no reconocida"):
            omega.discover_year(INDEX.replace(b"December 1", b"INVALID 1"),
                                omega.INDEX + "2026", 2026, date(2026, 12, 6), 14)

    def test_snapshot_is_idempotent_and_preserves_corrections(self):
        source = "https://www.omegatiming.com/File/results.lef"
        with patch.object(omega, "load_source", return_value=(XML, source)):
            first = omega.snapshot("https://www.omegatiming.com/event")
            again = omega.snapshot("https://www.omegatiming.com/event")
        with patch.object(omega, "load_source", return_value=(XML.replace(b"22.57", b"22.58"), source)):
            corrected = omega.snapshot("https://www.omegatiming.com/event")
        self.assertEqual(first["content_sha256"], again["content_sha256"])
        self.assertNotEqual(first["content_sha256"], corrected["content_sha256"])
        self.assertEqual(first["result_count"], 2)
        self.assertEqual(first["snapshot"]["stats"]["excluded_status"], {"DSQ": 1})

    def test_write_verifies_persisted_row_and_rejects_unexpected_responses(self):
        row = {"source_url": "https://www.omegatiming.com/File/a.lef",
               "content_sha256": "a" * 64, "result_count": 2,
               "observed_at": "2026-12-06T12:00:00+00:00"}
        post = Mock(status_code=201)
        get = Mock(status_code=200)
        get.json.return_value = [{"result_count": 2, "observed_at": row["observed_at"]}]
        with patch.object(omega.requests, "post", return_value=post) as write, \
             patch.object(omega.requests, "get", return_value=get):
            self.assertEqual(omega.store(row, "https://supabase.test", "key"), "verificada en Supabase")
            self.assertEqual(write.call_args.kwargs["headers"]["Prefer"],
                             "resolution=merge-duplicates,return=minimal")
            get.json.return_value = []
            with self.assertRaisesRegex(ValueError, "No se pudo verificar"):
                omega.store(row, "https://supabase.test", "key")

    def test_cli_fails_wrong_project_and_reports_partial_failure(self):
        with patch.dict(os.environ, {"SUPABASE_URL": "https://incorrect.test",
                                    "SUPABASE_SERVICE_ROLE_KEY": "key"}), \
             redirect_stderr(StringIO()):
            self.assertEqual(omega.main(["--url", "https://www.omegatiming.com/event", "--upsert"]), 1)
        with patch.object(omega, "snapshot", side_effect=[
                {"result_count": 2}, ValueError("fuente invalida")]), \
             redirect_stdout(StringIO()), redirect_stderr(StringIO()):
            self.assertEqual(omega.main(["--url", "https://www.omegatiming.com/a",
                                         "--url", "https://www.omegatiming.com/b"]), 1)

    def test_check_connection_uses_credentials_without_writing(self):
        response = Mock(status_code=200)
        response.json.return_value = [{"source_url": "https://www.omegatiming.com/File/a.lef"}]
        with patch.dict(os.environ, {"SUPABASE_URL": omega.SUITE_URL,
                                    "SUPABASE_SERVICE_ROLE_KEY": "key"}), \
             patch.object(omega.requests, "get", return_value=response) as read, \
             patch.object(omega.requests, "post") as write, redirect_stdout(StringIO()):
            self.assertEqual(omega.main(["--check-connection"]), 0)
            self.assertEqual(read.call_args.kwargs["headers"]["Authorization"], "Bearer key")
            write.assert_not_called()
        response.status_code = 302
        with patch.object(omega.requests, "get", return_value=response):
            with self.assertRaisesRegex(ValueError, "Respuesta inesperada"):
                omega.check_connection("https://supabase.test/rest/v1", "key")

    @unittest.skipUnless(os.environ.get("OMEGA_TEST_REST_URL"), "PostgREST aislado no configurado")
    def test_isolated_postgrest_insert_repeat_and_correction(self):
        url = os.environ["OMEGA_TEST_REST_URL"]
        self.assertTrue(url.startswith("http://127.0.0.1:"))
        key = os.environ["OMEGA_TEST_REST_TOKEN"]
        source = "https://www.omegatiming.com/File/test-integration.lef"
        with patch.object(omega, "load_source", return_value=(XML, source)):
            first = omega.snapshot("https://www.omegatiming.com/test-event")
        first["observed_at"] = "2026-12-06T12:00:00+00:00"
        self.assertEqual(omega.store(first, url, key), "verificada en Supabase")
        first["observed_at"] = "2026-12-07T12:00:00+00:00"
        self.assertEqual(omega.store(first, url, key), "verificada en Supabase")
        with patch.object(omega, "load_source", return_value=(XML.replace(b"22.57", b"22.58"), source)):
            corrected = omega.snapshot("https://www.omegatiming.com/test-event")
        self.assertEqual(omega.store(corrected, url, key), "verificada en Supabase")
        response = omega.requests.get(
            url + "/omega_result_snapshots",
            headers={"Authorization": f"Bearer {key}"},
            params={"source_url": "eq." + source, "select": "content_sha256,result_count,observed_at"},
            timeout=10,
        )
        response.raise_for_status()
        rows = response.json()
        self.assertEqual(len(rows), 2)
        original = next(row for row in rows if row["content_sha256"] == first["content_sha256"])
        self.assertEqual(original["result_count"], 2)
        self.assertEqual(omega.datetime.fromisoformat(original["observed_at"]),
                         omega.datetime.fromisoformat(first["observed_at"]))

    @unittest.skipUnless(os.environ.get("OMEGA_TEST_LIVE_URL"), "Fuente real no configurada")
    def test_isolated_postgrest_with_real_competition(self):
        url = os.environ["OMEGA_TEST_REST_URL"]
        self.assertTrue(url.startswith("http://127.0.0.1:"))
        row = omega.snapshot(os.environ["OMEGA_TEST_LIVE_URL"])
        self.assertGreater(row["result_count"], 1000)
        key = os.environ["OMEGA_TEST_REST_TOKEN"]
        self.assertEqual(omega.store(row, url, key), "verificada en Supabase")
        self.assertEqual(omega.store(row, url, key), "verificada en Supabase")


if __name__ == "__main__":
    unittest.main()
