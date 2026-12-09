import sys
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import drop_status_web


class DropStatusDeduplicationTests(unittest.TestCase):
    def setUp(self):
        self.allow_loopback = drop_status_web.app.config.get("ALLOW_LOOPBACK_WITHOUT_AUTH")
        self.tasks = drop_status_web.TASKS.copy()
        self.active_task_id = drop_status_web.ACTIVE_TASK_ID
        drop_status_web.app.config["ALLOW_LOOPBACK_WITHOUT_AUTH"] = True
        drop_status_web.TASKS.clear()
        drop_status_web.ACTIVE_TASK_ID = None
        self.client = drop_status_web.app.test_client()

    def tearDown(self):
        drop_status_web.app.config["ALLOW_LOOPBACK_WITHOUT_AUTH"] = self.allow_loopback
        drop_status_web.TASKS.clear()
        drop_status_web.TASKS.update(self.tasks)
        drop_status_web.ACTIVE_TASK_ID = self.active_task_id

    def test_deletes_only_duplicate_rows_without_unique_data(self):
        records = [
            {
                "id": "keeper",
                "fields": {"Domain": "example.com", "Status": "", "RDAP": "free"},
            },
            {"id": "redundant", "fields": {"Domain": "www.example.com", "RDAP": "free"}},
            {"id": "conflict", "fields": {"Domain": "example.com", "Status": "special"}},
            {"id": "other", "fields": {"Domain": "other.com"}},
        ]
        session = object()

        with (
            patch.dict("os.environ", {"AIRTABLE_TOKEN": "test-token"}),
            patch.object(
                drop_status_web,
                "request_json",
                side_effect=[
                    {"records": records},
                    {"records": [{"id": "redundant", "deleted": True}]},
                ],
            ) as request_json,
            patch.object(drop_status_web.time, "sleep"),
        ):
            deleted, preserved = drop_status_web.deduplicate_airtable_domains(session)

        self.assertEqual((deleted, preserved), (1, 1))
        self.assertEqual(request_json.call_args_list[0].args[:2], (session, "GET"))
        delete_call = request_json.call_args_list[1]
        self.assertEqual(delete_call.args[:2], (session, "DELETE"))
        self.assertEqual(delete_call.kwargs["params"], [("records[]", "redundant")])

    def test_drop_status_page_exposes_opt_in_cleanup(self):
        response = self.client.get("/")

        self.assertEqual(response.status_code, 200)
        self.assertIn(b"deduplicate-domains", response.data)

    def test_run_passes_dedupe_option_to_worker(self):
        with (
            patch.object(
                drop_status_web,
                "configuration_status",
                return_value={"airtable": True, "ahrefs": True, "access_password": True},
            ),
            patch.object(drop_status_web, "cleanup_tasks"),
            patch.object(drop_status_web.threading, "Thread") as thread,
        ):
            response = self.client.post(
                "/api/run",
                json={
                    "scope": drop_status_web.WAYBACK_YEARS_SCOPE,
                    "max_domains": 17,
                    "apply": True,
                    "deduplicate_domains": True,
                },
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            thread.call_args.kwargs["args"],
            (
                response.get_json()["task_id"],
                17,
                True,
                drop_status_web.WAYBACK_YEARS_SCOPE,
                True,
            ),
        )
        thread.return_value.start.assert_called_once()

    def test_cleanup_runs_before_wayback_candidate_selection(self):
        task_id = "test-task"
        drop_status_web.TASKS[task_id] = {
            "status": "queued",
            "processed": 0,
            "total": 0,
            "stop": False,
            "events": [],
            "event_lock": threading.Lock(),
        }
        drop_status_web.ACTIVE_TASK_ID = task_id
        call_order = []

        with (
            patch.object(drop_status_web.requests, "Session") as session_factory,
            patch.object(
                drop_status_web,
                "deduplicate_airtable_domains",
                side_effect=lambda _session: (call_order.append("deduplicate") or (1, 0)),
            ),
            patch.object(
                drop_status_web,
                "fetch_pending_records",
                side_effect=lambda *_args: (call_order.append("select") or []),
            ),
            patch.object(drop_status_web, "add_event"),
        ):
            drop_status_web.run_job(task_id, 17, True, drop_status_web.WAYBACK_YEARS_SCOPE, True)

        self.assertEqual(call_order, ["deduplicate", "select"])
        session_factory.return_value.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()