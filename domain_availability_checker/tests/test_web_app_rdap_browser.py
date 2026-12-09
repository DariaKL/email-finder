import unittest
from unittest.mock import Mock, patch

import web_app


class BrowserRdapRouteTests(unittest.TestCase):
    def setUp(self):
        self.client = web_app.app.test_client()
        with web_app.domain_status_lock:
            web_app.rdap_browser_job = None
            web_app.domain_status_processes.clear()
            web_app.domain_status_logs["rdap"].clear()

    def start_job(self):
        table = Mock()
        with (
            patch.object(web_app, "_domain_status_environment", return_value={"AIRTABLE_TOKEN": "test"}),
            patch.object(web_app.rdap_worker.Api, "table", return_value=table),
            patch.object(
                web_app.rdap_worker,
                "load_targets",
                return_value=({"sample.br": ["rec1", "rec2"]}, 2),
            ),
            patch.object(
                web_app.rdap_worker,
                "load_bootstrap",
                return_value={"br": ("https://rdap.registro.br",)},
            ),
        ):
            response = self.client.post("/domain-status/start/rdap", json={})
        self.assertEqual(response.status_code, 200)
        return response.get_json(), table

    def test_browser_result_writes_only_allowlisted_domain_records(self):
        started, table = self.start_job()
        with patch.object(web_app.rdap_worker, "write_batch") as write_batch:
            response = self.client.post(
                "/domain-status/rdap-browser/results",
                json={
                    "job_id": started["job_id"],
                    "results": [{"domain": "sample.br", "status": "free"}],
                },
            )

        self.assertEqual(response.status_code, 200)
        write_batch.assert_called_once_with(
            table,
            [
                {"id": "rec1", "fields": {"RDAP": "free"}},
                {"id": "rec2", "fields": {"RDAP": "free"}},
            ],
        )

    def test_browser_result_rejects_domain_outside_job(self):
        started, _table = self.start_job()
        with patch.object(web_app.rdap_worker, "write_batch") as write_batch:
            response = self.client.post(
                "/domain-status/rdap-browser/results",
                json={
                    "job_id": started["job_id"],
                    "results": [{"domain": "other.br", "status": "free"}],
                },
            )

        self.assertEqual(response.status_code, 400)
        write_batch.assert_not_called()


if __name__ == "__main__":
    unittest.main()