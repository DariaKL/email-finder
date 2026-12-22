import os
import sys
import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import airtable_donor_status as donor_status
import instant_bulk_to_sheets as instant_bulk


class InstantDomainCheckerTests(unittest.TestCase):
    def test_domain_deduplication_deletes_only_rows_subsumed_by_keeper(self):
        table = Mock()
        table.all.return_value = [
            {
                "id": "keeper",
                "fields": {"Domain": "example.com", "Status": "active", "Notes": "kept"},
            },
            {"id": "redundant", "fields": {"Domain": "EXAMPLE.COM", "Status": "active"}},
            {"id": "conflict", "fields": {"Domain": "example.com", "Status": "pending"}},
            {"id": "other", "fields": {"Domain": "other.com"}},
        ]
        table.batch_delete.return_value = [{"id": "redundant", "deleted": True}]

        deleted, preserved = donor_status.deduplicate_domain_records(table)

        self.assertEqual((deleted, preserved), (1, 1))
        table.batch_delete.assert_called_once_with(["redundant"])

    def test_instant_deduplicates_before_loading_check_candidates(self):
        table = Mock()
        with (
            patch.object(donor_status, "deduplicate_domain_records", return_value=(2, 0)) as deduplicate,
            patch.object(donor_status, "instant_record_pages", return_value=iter([])),
            patch.dict(os.environ, {"INSTANT_BATCH_SIZE": "5000"}),
        ):
            donor_status.process_instant_table(table, deduplicate_domains=True)

        deduplicate.assert_called_once_with(table)

    def test_instant_batch_size_can_be_configured_up_to_5000(self):
        self.assertEqual(donor_status.validate_instant_batch_size(5000), 5000)
        with self.assertRaises(ValueError):
            donor_status.validate_instant_batch_size(5001)
        with patch.dict(os.environ, {"INSTANT_BATCH_SIZE": "5000"}):
            self.assertEqual(donor_status.configured_instant_batch_size(), 5000)
        with patch.dict(os.environ, {"INSTANT_BATCH_SIZE": "2500"}):
            self.assertEqual(donor_status.configured_instant_batch_size(), 2500)

    def test_instant_headless_mode_can_be_configured(self):
        with patch.dict(os.environ, {"INSTANT_HEADLESS": "false"}):
            self.assertFalse(donor_status.configured_instant_headless())
        with patch.dict(os.environ, {"INSTANT_HEADLESS": "true"}):
            self.assertTrue(donor_status.configured_instant_headless())

    def test_virtual_display_is_skipped_for_headless_and_windows(self):
        self.assertIsInstance(instant_bulk.instant_display_context(True), nullcontext)
        with patch.object(instant_bulk.os, "name", "nt"):
            self.assertIsInstance(instant_bulk.instant_display_context(False), nullcontext)

    def test_instant_navigation_waits_for_commit_then_bulk_form(self):
        page = Mock()
        response = Mock()
        page.goto.return_value = response

        result = instant_bulk.open_instant_bulk_page(page)

        self.assertIs(result, response)
        page.goto.assert_called_once_with(
            instant_bulk.INSTANT_BULK_URL,
            wait_until="commit",
            timeout=instant_bulk.INSTANT_NAVIGATION_TIMEOUT_MS,
        )
        page.locator.assert_called_once_with(instant_bulk.INSTANT_FORM_SELECTOR)
        page.locator.return_value.first.wait_for.assert_called_once_with(
            state="attached",
            timeout=instant_bulk.INSTANT_FORM_READY_TIMEOUT_MS,
        )

    def test_instant_form_and_text_input_selectors_match_bulk_input_element(self):
        self.assertIn('input[placeholder*="pavilion.com"]', instant_bulk.INSTANT_FORM_SELECTOR)
        self.assertIn('input[placeholder*="pavilion.com"]', instant_bulk.INSTANT_TEXT_INPUT_SELECTOR)
        self.assertIn('input[placeholder*="Type or paste more domains"]', instant_bulk.INSTANT_TEXT_INPUT_SELECTOR)

    def test_bulk_text_input_fills_multiline_domain_list(self):
        text_input = Mock()

        instant_bulk.fill_bulk_text_input(text_input, "one.example\ntwo.example")

        text_input.first.click.assert_called_once_with()
        text_input.first.fill.assert_called_once_with("one.example\ntwo.example")

    def test_csv_upload_timeout_falls_back_to_text_input(self):
        file_input = Mock()
        file_input.first.set_input_files.side_effect = instant_bulk.PlaywrightTimeoutError("timeout")

        with patch("builtins.print"):
            uploaded = instant_bulk.try_upload_instant_csv(file_input, "batch.csv")

        self.assertFalse(uploaded)
        file_input.first.set_input_files.assert_called_once_with(
            "batch.csv",
            timeout=instant_bulk.INSTANT_CSV_UPLOAD_TIMEOUT_MS,
        )

    def test_virtual_display_is_created_for_headful_linux(self):
        display = Mock()
        pyvirtualdisplay = Mock(Display=Mock(return_value=display))
        with (
            patch.object(instant_bulk.os, "name", "posix"),
            patch.dict(os.environ, {"DISPLAY": ""}),
            patch.dict(sys.modules, {"pyvirtualdisplay": pyvirtualdisplay}),
        ):
            context = instant_bulk.instant_display_context(False)

        self.assertIs(context, display)
        pyvirtualdisplay.Display.assert_called_once_with(visible=False, size=(1280, 1024))

    def test_instant_api_registration_state_maps_to_status(self):
        self.assertEqual(
            instant_bulk.instant_api_status({"isRegistered": True, "isRegisteredAsOf": "2026-12-01"}),
            ("taken", "Instant API snapshot (2026-12-01)"),
        )
        self.assertEqual(
            instant_bulk.instant_api_status({"isRegistered": False}),
            ("available", "Instant API snapshot"),
        )
        self.assertIsNone(instant_bulk.instant_api_status({"isRegistered": None}))

    def test_instant_storage_state_path_uses_configured_file(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            state_path = Path(temp_dir) / "instant-state.json"
            state_path.write_text('{"cookies": [], "origins": []}', encoding="utf-8")
            with patch.dict(os.environ, {"INSTANT_STORAGE_STATE_PATH": str(state_path)}):
                self.assertEqual(instant_bulk.instant_storage_state_path(), state_path)

    def test_missing_configured_instant_storage_state_fails_clearly(self):
        with patch.dict(os.environ, {"INSTANT_STORAGE_STATE_PATH": "missing-state.json"}):
            with self.assertRaisesRegex(FileNotFoundError, "Instant storage state file not found"):
                instant_bulk.instant_storage_state_path()

    def test_uses_official_mcp_fallback_when_instant_check_is_blocked(self):
        with patch.object(
            donor_status,
            "scrape_instant_batch",
            side_effect=donor_status.InstantAccessError("/services/check HTTP 403"),
        ) as scrape:
            with patch.object(
                donor_status,
                "check_instant_via_mcp",
                return_value=({"example.com": "taken"}, {"2026-11-15"}),
            ) as mcp:
                result = donor_status.check_instant(["example.com"])

        self.assertEqual(result, {"example.com": "taken"})
        scrape.assert_called_once()
        mcp.assert_called_once_with(["example.com"])

    def test_uses_dated_mcp_fallback_when_chromium_page_crashes(self):
        with (
            patch.object(
                donor_status,
                "scrape_instant_batch",
                side_effect=RuntimeError("Page.wait_for_timeout: Page crashed"),
            ) as scrape,
            patch.object(
                donor_status,
                "check_instant_via_mcp",
                return_value=({"example.com": "taken"}, {"2026-12-10"}),
            ) as mcp,
            patch("builtins.print") as print_log,
        ):
            result = donor_status.check_instant(["example.com"])

        self.assertEqual(result, {"example.com": "taken"})
        scrape.assert_called_once()
        mcp.assert_called_once_with(["example.com"])
        self.assertTrue(any("2026-12-10; not live" in str(call) for call in print_log.call_args_list))

    def test_mcp_maps_status_and_reports_snapshot_date(self):
        initialize = Mock()
        initialize.headers = {"Mcp-Session-Id": "test-session"}
        initialize.json.return_value = {"result": {}}
        initialized = Mock()
        result = Mock()
        result.json.return_value = {
            "result": {
                "structuredContent": {
                    "results": [
                        {
                            "label": "ibert",
                            "tld": "me",
                            "isRegistered": True,
                            "isRegisteredAsOf": "2026-11-15",
                        },
                        {
                            "label": "foo",
                            "tld": "net",
                            "isRegistered": False,
                            "isRegisteredAsOf": "2026-11-15",
                        },
                        {"label": "example", "tld": "org", "isRegistered": None},
                    ]
                }
            }
        }
        session = Mock()
        session.__enter__ = Mock(return_value=session)
        session.__exit__ = Mock(return_value=False)
        session.post.side_effect = [initialize, initialized, result]

        with patch.object(donor_status.requests, "Session", return_value=session):
            statuses, snapshot_dates = donor_status.check_instant_via_mcp(
                [
                    "m3u.ibert.me",
                    "foo.net",
                    "blog.foo.net",
                    "example.org",
                    "razro",
                    "67.211.223.35",
                ]
            )

        self.assertEqual(statuses, {"m3u.ibert.me": "taken", "foo.net": "available"})
        self.assertEqual(snapshot_dates, {"2026-11-15"})
        self.assertEqual(session.post.call_count, 3)
        self.assertEqual(
            session.post.call_args_list[2].kwargs["json"]["params"]["arguments"]["domains"],
            ["ibert.me", "foo.net", "example.org"],
        )

    def test_registrable_domain_uses_public_suffix_rules(self):
        self.assertEqual(donor_status.registrable_domain("foo.bar.co.uk"), "bar.co.uk")
        self.assertEqual(donor_status.registrable_domain("razro"), "")
        self.assertEqual(donor_status.registrable_domain("67.211.223.35"), "")

    def test_retries_when_instant_returns_no_confirmed_statuses(self):
        domains = ["example.com"]
        unknown = {"example.com": ("unknown", "bulk-check HTTP=none; API items=0; DOM rows=0")}
        available = {"example.com": ("available", "Continue")}

        with (
            patch.object(donor_status, "scrape_instant_batch", side_effect=[unknown, available]) as scrape,
            patch.object(donor_status.time, "sleep"),
        ):
            result = donor_status.check_instant(domains)

        self.assertEqual(result, {"example.com": "available"})
        self.assertEqual(scrape.call_count, 2)

    def test_returns_none_after_all_attempts_have_no_confirmed_statuses(self):
        domains = ["example.com"]
        unknown = {"example.com": ("unknown", "bulk-check HTTP=[503]; API items=0; DOM rows=0")}

        with (
            patch.object(donor_status, "scrape_instant_batch", return_value=unknown) as scrape,
            patch.object(donor_status.time, "sleep"),
        ):
            result = donor_status.check_instant(domains)

        self.assertIsNone(result)
        self.assertEqual(scrape.call_count, donor_status.SETTINGS["max_batch_attempts"])


if __name__ == "__main__":
    unittest.main()