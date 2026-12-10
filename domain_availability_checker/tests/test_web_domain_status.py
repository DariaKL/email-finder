import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import web_app


class DomainStatusWebTests(unittest.TestCase):
    def setUp(self):
        self.processes = web_app.domain_status_processes.copy()
        self.stop_requested = web_app.domain_status_stop_requested.copy()
        web_app.domain_status_processes.clear()
        for mode in web_app.DOMAIN_STATUS_MODES:
            web_app.domain_status_stop_requested[mode] = False
            web_app.domain_status_logs[mode].clear()
        self.client = web_app.app.test_client()

    def tearDown(self):
        web_app.domain_status_processes.clear()
        web_app.domain_status_processes.update(self.processes)
        web_app.domain_status_stop_requested.update(self.stop_requested)

    def test_requested_worker_stop_is_not_reported_as_error(self):
        process = Mock(pid=321)
        process.poll.side_effect = [None, 1]
        web_app.domain_status_processes["rdap"] = process

        with patch.object(web_app.subprocess, "run") as stop_process:
            stopped = self.client.post("/domain-status/stop/rdap")
            response = self.client.get("/domain-status/state")

        self.assertEqual(stopped.status_code, 200)
        stop_process.assert_called_once()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["workers"]["rdap"]["status"], "stopped")

    def test_status_page_renders_targeted_rdap_resume_option(self):
        response = self.client.get("/")

        self.assertEqual(response.status_code, 200)
        self.assertIn(b"Vlad", response.data)
        self.assertIn(b"Dasha", response.data)
        self.assertIn(b"instantDeduplicateDomains", response.data)
        self.assertIn(b"domainStatusRdapRecheckNeedToCheck", response.data)
        self.assertIn(b"recheck_need_to_check", response.data)

    def test_dasha_uses_the_standard_email_search_worker(self):
        with (
            patch.object(web_app, "tasks", {}),
            patch.object(web_app.threading, "Thread") as thread,
        ):
            response = self.client.post("/start", json={"table": "Dasha"})

        self.assertEqual(response.status_code, 200)
        args = thread.call_args.kwargs["args"]
        self.assertEqual(args[1], "Dasha")
        thread.return_value.start.assert_called_once()

    def test_instant_can_request_duplicate_cleanup_before_start(self):
        process = Mock(pid=321, stdout=None)
        process.poll.return_value = None

        with (
            patch.object(web_app, "_domain_status_environment", return_value={"AIRTABLE_TOKEN": "test-token"}),
            patch.object(web_app.subprocess, "Popen", return_value=process) as popen,
            patch.object(web_app.threading, "Thread") as thread,
        ):
            response = self.client.post(
                "/domain-status/start/instant",
                json={"deduplicate_domains": True},
            )

        self.assertEqual(response.status_code, 200)
        command = popen.call_args.args[0]
        self.assertIn("--instant-only", command)
        self.assertIn("--deduplicate-domains-before-instant", command)
        thread.return_value.start.assert_called_once()

    def test_rdap_starts_server_worker_in_need_to_check_resume_mode(self):
        process = Mock(pid=321, stdout=None)
        process.poll.return_value = None

        with (
            patch.object(web_app, "_domain_status_environment", return_value={"AIRTABLE_TOKEN": "test-token"}),
            patch.object(web_app.subprocess, "Popen", return_value=process) as popen,
            patch.object(web_app.threading, "Thread") as thread,
        ):
            response = self.client.post("/domain-status/start/rdap", json={"recheck_need_to_check": True})

        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertEqual(payload["mode"], "rdap")
        self.assertNotIn("browser_rdap", payload)
        command = popen.call_args.args[0]
        self.assertTrue(command[4].endswith("rdap_availability_worker.py"))
        self.assertIn("--recheck-need-to-check", command)
        thread.return_value.start.assert_called_once()

    def test_rdap_default_start_uses_server_worker_without_recheck_flags(self):
        process = Mock(pid=321, stdout=None)
        process.poll.return_value = None

        with (
            patch.object(web_app, "_domain_status_environment", return_value={"AIRTABLE_TOKEN": "test-token"}),
            patch.object(web_app.subprocess, "Popen", return_value=process) as popen,
            patch.object(web_app.threading, "Thread") as thread,
        ):
            response = self.client.post("/domain-status/start/rdap")

        self.assertEqual(response.status_code, 200)
        command = popen.call_args.args[0]
        self.assertTrue(command[4].endswith("rdap_availability_worker.py"))
        self.assertNotIn("--recheck-existing", command)
        self.assertNotIn("--recheck-need-to-check", command)
        thread.return_value.start.assert_called_once()

    def test_rdap_rejects_conflicting_recheck_modes_before_starting_worker(self):
        with (
            patch.object(web_app, "_domain_status_environment", return_value={"AIRTABLE_TOKEN": "test-token"}),
            patch.object(web_app.subprocess, "Popen") as popen,
        ):
            response = self.client.post(
                "/domain-status/start/rdap",
                json={"recheck_existing": True, "recheck_need_to_check": True},
            )

        self.assertEqual(response.status_code, 400)
        popen.assert_not_called()

    def test_rdap_page_does_not_fetch_registries_from_browser(self):
        response = self.client.get("/")

        self.assertEqual(response.status_code, 200)
        self.assertNotIn(b"runBrowserRdap", response.data)
        self.assertNotIn(b"/domain-status/rdap-browser/", response.data)


if __name__ == "__main__":
    unittest.main()