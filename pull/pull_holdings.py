"""
pull_holdings.py
----------------
Read-only. Pulls today's holdings for every open investment (brokerage-type)
account and writes:

    <data dir>/holdings.csv
        Account | Account ID | Account Subtype | Security | Ticker | Security Type |
        Quantity | Price | Price Date | Value | Cost Basis | Is Manual |
        Last Synced At | Account Balance | Period Start | Period Change $ |
        Period Change % | Pulled At

One row per security per account (Monarch's "aggregate holdings"). Cost Basis is
0 or blank when the institution doesn't report it. Account Balance is the account's
Monarch balance at pull time (last sync), for comparing with the holdings total. Accounts with no holdings (cash-only
or balance-only links such as pensions) get no rows; the summary printed at the end
shows each account's holdings total next to its Monarch balance.

Period Change $ (per share) and % are Monarch's price change of each security from --start-date
(default: Dec 31 of last year, so the year to date) to today, on today's
quantity: the holding's change is Quantity x Period Change $, ignoring buys and sells.

Usage:
    python pull/pull_holdings.py
    python pull/pull_holdings.py --output-dir ~/somewhere
    python pull/pull_holdings.py --start-date 2026-06-30
"""

import argparse
import asyncio
import csv
from datetime import date, datetime
from pathlib import Path

from gql import gql

from common.client import get_monarch_client
from common.config import data_dir
from common.monarch_api import configure_monarch_api

configure_monarch_api()

FIELDS = [
    "Account", "Account ID", "Account Subtype", "Security", "Ticker", "Security Type",
    "Quantity", "Price", "Price Date", "Value", "Cost Basis", "Is Manual",
    "Last Synced At", "Account Balance", "Period Start", "Period Change $", "Period Change %", "Pulled At",
]

# The client's get_account_holdings() query, with the period's start date as a parameter.
HOLDINGS = gql("""
query PullHoldings($input: PortfolioInput) {
  portfolio(input: $input) {
    aggregateHoldings {
      edges {
        node {
          id quantity basis totalValue securityPriceChangeDollars securityPriceChangePercent lastSyncedAt
          holdings { id type typeDisplay name ticker closingPrice isManual closingPriceUpdatedAt }
          security { id name type ticker typeDisplay currentPrice currentPriceUpdatedAt closingPrice
                     closingPriceUpdatedAt }
        }
      }
    }
  }
}
""")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Export Monarch investment holdings to CSV.")
    parser.add_argument("--output-dir", type=Path, default=data_dir())
    parser.add_argument("--start-date", default=f"{date.today().year - 1}-12-31",
                        help="Start of the period for each holding's price change (default: Dec 31 of last year).")
    return parser.parse_args()


def holding_row(node: dict, acct: dict, pulled_at: str, start: str) -> dict:
    security = node.get("security") or {}
    # Manual holdings have no linked security; their details sit on the holding itself.
    first = (node.get("holdings") or [{}])[0]
    return {
        "Account": acct.get("displayName", ""),
        "Account ID": acct.get("id", ""),
        "Account Subtype": (acct.get("subtype") or {}).get("name", ""),
        "Security": security.get("name") or first.get("name", ""),
        "Ticker": security.get("ticker") or first.get("ticker") or "",
        "Security Type": security.get("typeDisplay") or first.get("typeDisplay", ""),
        "Quantity": node.get("quantity", ""),
        "Price": security.get("currentPrice") or first.get("closingPrice") or "",
        "Price Date": (security.get("currentPriceUpdatedAt") or first.get("closingPriceUpdatedAt") or "")[:10],
        "Value": node.get("totalValue", ""),
        "Cost Basis": node.get("basis") if node.get("basis") is not None else "",
        "Is Manual": any(h.get("isManual") for h in node.get("holdings") or []),
        "Last Synced At": node.get("lastSyncedAt") or "",
        "Account Balance": acct.get("currentBalance", ""),
        "Period Start": start,
        "Period Change $": node.get("securityPriceChangeDollars") if node.get("securityPriceChangeDollars") is not None else "",
        "Period Change %": node.get("securityPriceChangePercent") if node.get("securityPriceChangePercent") is not None else "",
        "Pulled At": pulled_at,
    }


async def main() -> None:
    args = parse_args()
    mm = await get_monarch_client()
    pulled_at = datetime.now().isoformat(timespec="seconds")

    accounts = [
        a for a in (await mm.get_accounts()).get("accounts", [])
        if (a.get("type") or {}).get("name") == "brokerage" and not a.get("deactivatedAt")
    ]
    print(f"Found {len(accounts)} open investment accounts.")

    rows = []
    for acct in sorted(accounts, key=lambda a: a.get("displayName", "").lower()):
        result = await mm.gql_call(operation="PullHoldings", graphql_query=HOLDINGS, variables={"input": {
            "accountIds": [str(acct["id"])], "startDate": args.start_date,
            "endDate": date.today().isoformat(), "includeHiddenHoldings": True}})
        edges = (((result or {}).get("portfolio") or {}).get("aggregateHoldings") or {}).get("edges") or []
        acct_rows = [holding_row(e["node"], acct, pulled_at, args.start_date) for e in edges if e.get("node")]
        rows.extend(acct_rows)
        total = sum(float(r["Value"] or 0) for r in acct_rows)
        balance = float(acct.get("currentBalance") or 0)
        flag = "" if abs(total - balance) < 1 or not acct_rows else f"  (balance {balance:,.2f}, diff {balance - total:,.2f})"
        print(f"  {acct.get('displayName')}: {len(acct_rows)} holdings, {total:,.2f}{flag}")

    out = args.output_dir / "holdings.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Saved {len(rows)} holdings to {out}")


if __name__ == "__main__":
    asyncio.run(main())
