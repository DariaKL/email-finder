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
        self.browser_job = web_app.rdap_browser_job
        web_app.rdap_browser_job = None
        web_app.domain_status_processes.clear()
        for mode in web_app.DOMAIN_STATUS_MODES:
            web_app.domain_status_stop_requested[mode] = False
            web_app.domain_status_logs[mode].clear()
        self.client = web_app.app.test_client()

    def tearDown(self):
        web_app.domain_status_processes.clear()
        web_app.domain_status_processes.update(self.processes)
        web_app.domain_status_stop_requested.update(self.stop_requested)
        web_app.rdap_browser_job = self.browser_job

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
        self.assertIn(b"instantDeduplicateDomains", response.data)
        self.assertIn(b"domainStatusRdapRecheckNeedToCheck", response.data)
        self.assertIn(b"recheck_need_to_check", response.data)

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

    def test_rdap_can_be_started_in_need_to_check_resume_mode(self):
        table = Mock()

        with (
            patch.object(web_app, "_domain_status_environment", return_value={"AIRTABLE_TOKEN": "test-token"}),
            patch.object(web_app.rdap_worker.Api, "table", return_value=table),
            patch.object(
                web_app.rdap_worker,
                "load_targets",
                return_value=({"example.com": ["rec1"]}, 1),
            ) as load_targets,
            patch.object(
                web_app.rdap_worker,
                "load_bootstrap",
                return_value={"com": ("https://rdap.example",)},
            ),
        ):
            response = self.client.post("/domain-status/start/rdap", json={"recheck_need_to_check": True})

        self.assertEqual(response.status_code, 200)
        load_targets.assert_called_once_with(table, False, True)
        payload = response.get_json()
        self.assertTrue(payload["browser_rdap"])
        self.assertEqual(payload["targets"], [{"domain": "example.com", "endpoint": "https://rdap.example"}])


if __name__ == "__main__":
    unittest.main()