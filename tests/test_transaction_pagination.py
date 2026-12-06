"""Regression coverage for overlapping transaction pages."""

import importlib.util
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "transaction_pull", Path(__file__).resolve().parents[1] / "pull/pull_transactions_persist_batches.py"
)
transaction_pull = importlib.util.module_from_spec(spec)
spec.loader.exec_module(transaction_pull)


class TransactionPaginationTests(unittest.TestCase):
    def test_overlapping_pages_preserve_distinct_transactions_with_same_amount(self):
        first = {"id": "111111111111111111", "amount": -10}
        second = {"id": "111111111111111112", "amount": -10}
        self.assertEqual(
            transaction_pull.merge_transactions([first], [first.copy(), second]), [first, second]
        )

    def test_latest_version_updates_review_status_without_moving_row(self):
        first = {"id": "111111111111111111", "needsReview": True, "pending": True}
        other = {"id": "111111111111111112", "needsReview": True}
        latest = {**first, "needsReview": False, "pending": False}
        result = transaction_pull.merge_transactions([first, other], [latest])
        self.assertEqual(result, [latest, other])
        self.assertEqual([r for r in result if r.get("needsReview")], [other])

    def test_overlap_inside_first_page_is_deduplicated(self):
        row = {"id": "111111111111111111", "amount": 5}
        self.assertEqual(transaction_pull.merge_transactions([], [row, row.copy()]), [row])

    def test_missing_id_is_rejected_instead_of_silently_merging_rows(self):
        for row in ({"amount": 1}, {"id": "", "amount": 1}):
            with self.subTest(row=row), self.assertRaises(ValueError):
                transaction_pull.merge_transactions([], [row])


if __name__ == "__main__":
    unittest.main()
