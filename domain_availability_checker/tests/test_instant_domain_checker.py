import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import airtable_donor_status as donor_status


class InstantDomainCheckerTests(unittest.TestCase):
    def test_stops_without_retrying_when_instant_check_is_blocked(self):
        with patch.object(
            donor_status,
            "scrape_instant_batch",
            side_effect=donor_status.InstantAccessError("/services/check HTTP 403"),
        ) as scrape:
            result = donor_status.check_instant(["example.com"])

        self.assertIsNone(result)
        scrape.assert_called_once()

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