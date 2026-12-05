"""
pull_budgets.py
---------------
Read-only. Pulls the Monarch budget (planned amount per category per month, with
Monarch's actual and rollover) for a year and writes:

    <data dir>/budgets.csv
        Month | Category | Category ID | Group | Group Type | Planned | Actual |
        Remaining | Previous Month Rollover | Rollover Type | Pulled At

One row per category per month, including categories with no plan (Planned 0),
so actuals can be compared for every category. Amounts are as Monarch shows them
in the budget (expenses positive).

The client's built-in get_budgets() also asks for goals data, which fails on some
accounts; this asks for the budget amounts only.

Usage:
    python pull/pull_budgets.py                 # the current year
    python pull/pull_budgets.py --year 2027
    python pull/pull_budgets.py --output-dir ~/somewhere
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

FIELDS = ["Month", "Category", "Category ID", "Group", "Group Type", "Planned", "Actual", "Remaining",
          "Previous Month Rollover", "Rollover Type", "Pulled At"]

QUERY = gql("""
query PullBudgets($startDate: Date!, $endDate: Date!) {
  budgetData(startMonth: $startDate, endMonth: $endDate) {
    monthlyAmountsByCategory {
      category { id name group { id name type } }
      monthlyAmounts {
        month plannedCashFlowAmount actualAmount remainingAmount previousMonthRolloverAmount rolloverType
      }
    }
  }
}
""")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Export the Monarch budget (planned per category per month) to CSV.")
    parser.add_argument("--year", type=int, default=date.today().year)
    parser.add_argument("--output-dir", type=Path, default=data_dir())
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    mm = await get_monarch_client()
    pulled_at = datetime.now().isoformat(timespec="seconds")
    result = await mm.gql_call(operation="PullBudgets", graphql_query=QUERY,
                               variables={"startDate": f"{args.year}-01-01", "endDate": f"{args.year}-12-31"})
    rows = []
    for c in (result.get("budgetData") or {}).get("monthlyAmountsByCategory") or []:
        cat = c.get("category") or {}
        grp = cat.get("group") or {}
        for m in c.get("monthlyAmounts") or []:
            rows.append({
                "Month": m.get("month", ""), "Category": cat.get("name", ""), "Category ID": cat.get("id", ""),
                "Group": grp.get("name", ""), "Group Type": grp.get("type", ""),
                "Planned": m.get("plannedCashFlowAmount") or 0, "Actual": m.get("actualAmount") or 0,
                "Remaining": m.get("remainingAmount") or 0,
                "Previous Month Rollover": m.get("previousMonthRolloverAmount") or 0,
                "Rollover Type": m.get("rolloverType") or "", "Pulled At": pulled_at,
            })
    out = args.output_dir / "budgets.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    planned = {t: sum(float(r["Planned"]) for r in rows if r["Group Type"] == t) for t in ("income", "expense")}
    print(f"Saved {len(rows)} category-months for {args.year} to {out} "
          f"(planned income {planned['income']:,.0f}, expenses {planned['expense']:,.0f})")


if __name__ == "__main__":
    asyncio.run(main())
