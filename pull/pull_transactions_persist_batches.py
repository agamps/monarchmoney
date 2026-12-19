import asyncio
import sys
import argparse
import csv
import json
from pathlib import Path

from gql.transport.exceptions import TransportServerError

from common.monarch_api import configure_monarch_api
from common.client import get_monarch_client
from monarchmoney import MonarchMoney

from common.config import data_dir

# ----------------------------
# Config
# ----------------------------
DEFAULT_DATA_DIR = data_dir()
BATCH_SIZE = 100  # configurable
MAX_BATCH_RETRIES = 3
RETRY_DELAY_SECONDS = 2

configure_monarch_api()

# get_unreviewed.py sits next to this script; it holds the hidden-row query.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from get_unreviewed import add_hidden, fetch_hidden_unreviewed  # noqa: E402


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="Directory where transaction export files will be written.",
    )
    return parser.parse_args()


# Authentication handled by `common.client.get_monarch_client()`


async def fetch_transactions_with_reauth(
    mm: MonarchMoney, limit: int, offset: int
) -> tuple[MonarchMoney, dict]:
    for attempt in range(1, MAX_BATCH_RETRIES + 1):
        try:
            data = await mm.get_transactions(limit=limit, offset=offset)
            return mm, data
        except TransportServerError as e:
            if "401" not in str(e):
                raise

            print("Session expired. Re-running login and retrying batch...")
            mm = await get_monarch_client()
        except TimeoutError as e:
            if attempt == MAX_BATCH_RETRIES:
                raise RuntimeError(
                    f"Timed out fetching batch at offset={offset} after {MAX_BATCH_RETRIES} attempts."
                ) from e

            print(
                f"Timeout fetching batch at offset={offset} "
                f"(attempt {attempt}/{MAX_BATCH_RETRIES}). Retrying in {RETRY_DELAY_SECONDS}s..."
            )
            await asyncio.sleep(RETRY_DELAY_SECONDS)

    raise RuntimeError(f"Failed to fetch batch at offset={offset}.")


def flatten_transaction(txn: dict) -> dict:
    account = txn.get("account") or {}
    merchant = txn.get("merchant") or {}
    category = txn.get("category") or {}
    tags = txn.get("tags") or []

    return {
        "Transaction ID": txn.get("id"),
        "Account": account.get("displayName"),
        "Date": txn.get("date"),
        "Merchant": merchant.get("name") or txn.get("merchantName"),
        "Plaid Name": txn.get("plaidName") or txn.get("originalName"),
        "Amount": txn.get("amount"),
        "Category": category.get("name"),
        "Tags": ",".join(str(t.get("name")) for t in tags if t.get("name")),
        "Notes": txn.get("notes"),
        "Hide From Reports": txn.get("hideFromReports"),
        "Needs Review": txn.get("needsReview"),
    }


def write_json(path: Path, rows: list[dict]) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2, default=str)


def write_csv(path: Path, rows: list[dict]) -> None:
    flat_rows = [flatten_transaction(r) for r in rows]

    headers = [
        "Transaction ID",
        "Account",
        "Date",
        "Merchant",
        "Plaid Name",
        "Amount",
        "Category",
        "Tags",
        "Notes",
        "Hide From Reports",
        "Needs Review",
    ]

    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=headers, extrasaction="ignore")
        writer.writeheader()
        if flat_rows:
            writer.writerows(flat_rows)


def persist_outputs(
    all_json: Path,
    all_csv: Path,
    unreviewed_json: Path,
    unreviewed_csv: Path,
    all_transactions: list[dict],
    unreviewed_transactions: list[dict],
) -> None:
    write_json(all_json, all_transactions)
    write_csv(all_csv, all_transactions)
    write_json(unreviewed_json, unreviewed_transactions)
    write_csv(unreviewed_csv, unreviewed_transactions)


def merge_transactions(existing: list[dict], incoming: list[dict]) -> list[dict]:
    """Offset pages can overlap; keep one transaction per ID, using the latest version."""
    by_id: dict[str, dict] = {}
    for txn in [*existing, *incoming]:
        txn_id = txn.get("id")
        if txn_id is None or str(txn_id) == "":
            raise ValueError("Monarch returned a transaction without an ID")
        by_id[str(txn_id)] = txn
    return list(by_id.values())


async def main():
    args = parse_args()
    data_dir = args.data_dir
    data_dir.mkdir(parents=True, exist_ok=True)

    all_json = data_dir / "all_transactions.json"
    all_csv = data_dir / "all_transactions.csv"
    unreviewed_json = data_dir / "unreviewed_transactions.json"
    unreviewed_csv = data_dir / "unreviewed_transactions.csv"

    mm = await get_monarch_client()

    all_transactions: list[dict] = []
    unreviewed_transactions: list[dict] = []

    offset = 0
    batch_num = 0

    while True:
        batch_num += 1
        print(f"Fetching batch {batch_num} with offset={offset}, limit={BATCH_SIZE}...")

        mm, data = await fetch_transactions_with_reauth(mm, BATCH_SIZE, offset)
        transactions = data.get("allTransactions", {}).get("results", [])

        if not transactions:
            print("No more transactions returned.")
            break

        all_transactions = merge_transactions(all_transactions, transactions)
        unreviewed_transactions = [t for t in all_transactions if t.get("needsReview")]

        persist_outputs(
            all_json,
            all_csv,
            unreviewed_json,
            unreviewed_csv,
            all_transactions,
            unreviewed_transactions,
        )

        print(
            f"Saved after batch {batch_num}: "
            f"{len(all_transactions)} total, "
            f"{len(unreviewed_transactions)} unreviewed"
        )

        if len(transactions) < BATCH_SIZE:
            print("Last partial batch received. Finished.")
            break

        offset += BATCH_SIZE

    # The query above leaves out hidden transactions; add the hidden ones that need review
    # to the unreviewed files (not to all_transactions).
    mm, hidden = await fetch_hidden_unreviewed(mm)
    unreviewed_transactions = add_hidden(unreviewed_transactions, hidden)
    write_json(unreviewed_json, unreviewed_transactions)
    write_csv(unreviewed_csv, unreviewed_transactions)
    print(f"Hidden rows that need review: {len(hidden)} (in the unreviewed files only)")

    print("Done.")
    print(f"All transactions JSON: {all_json.resolve()}")
    print(f"All transactions CSV:  {all_csv.resolve()}")
    print(f"Unreviewed JSON:       {unreviewed_json.resolve()}")
    print(f"Unreviewed CSV:        {unreviewed_csv.resolve()}")


if __name__ == "__main__":
    asyncio.run(main())
