"""
pull_balance_history.py
-----------------------
Read-only. Pulls every account's current balance and its daily balance history
(Monarch's snapshots) and writes:

    <data dir>/balance_history.csv
        Account | Account ID | Date | Balance

    <data dir>/account_balances.csv
        Account | Account ID | Type | Subtype | Current Balance | Is Asset |
        Is Manual | Deactivated At | Display Last Updated At | Pulled At

Balances are signed the way Monarch shows net worth: assets positive,
liabilities (credit cards, loans) negative.

Usage:
    python pull/pull_balance_history.py
    python pull/pull_balance_history.py --output-dir ~/somewhere
"""

import argparse
import asyncio
import csv
from datetime import datetime
from pathlib import Path

from common.client import get_monarch_client
from common.config import data_dir
from common.monarch_api import configure_monarch_api

configure_monarch_api()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Export Monarch daily account balances to CSV.")
    parser.add_argument("--output-dir", type=Path, default=data_dir())
    return parser.parse_args()


def write_csv(path: Path, fields: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


async def main() -> None:
    args = parse_args()
    mm = await get_monarch_client()
    pulled_at = datetime.now().isoformat(timespec="seconds")

    accounts = (await mm.get_accounts()).get("accounts", [])
    print(f"Found {len(accounts)} accounts.")

    summary, history = [], []
    for acct in accounts:
        name, acct_id = acct.get("displayName", ""), acct.get("id", "")
        summary.append({
            "Account": name,
            "Account ID": acct_id,
            "Type": (acct.get("type") or {}).get("name", ""),
            "Subtype": (acct.get("subtype") or {}).get("name", ""),
            "Current Balance": acct.get("currentBalance", ""),
            "Is Asset": acct.get("isAsset", ""),
            "Is Manual": acct.get("isManual", ""),
            "Deactivated At": acct.get("deactivatedAt") or "",
            "Display Last Updated At": acct.get("displayLastUpdatedAt") or "",
            "Pulled At": pulled_at,
        })
        snapshots = await mm.get_account_history(int(acct_id))
        for snap in snapshots:
            history.append({
                "Account": name,
                "Account ID": acct_id,
                "Date": snap.get("date", ""),
                "Balance": snap.get("signedBalance", ""),
            })
        print(f"  {name}: {len(snapshots)} days")

    history.sort(key=lambda r: (r["Account"].lower(), r["Date"]))
    write_csv(args.output_dir / "account_balances.csv", list(summary[0]), summary)
    write_csv(args.output_dir / "balance_history.csv", ["Account", "Account ID", "Date", "Balance"], history)
    print(f"Saved {len(summary)} accounts and {len(history)} daily balances to {args.output_dir}")


if __name__ == "__main__":
    asyncio.run(main())
