"""Render the published close as a self-contained HTML report."""

from decimal import Decimal
from html import escape


def render(record):
    rows = record["summary"]
    audit = record["audits"]

    def money(value):
        return f"{Decimal(value):,.2f}"

    cards = ""
    for key, label in [
        ("incurred", "Incurred"),
        ("paid", "Gross paid"),
        ("recovered", "Reinsurance"),
        ("net_paid", "Net paid"),
    ]:
        total = sum(Decimal(r[key]) for r in rows)
        cards += f"<article>{label}<strong>₹{money(total)}</strong></article>"
    body = ""
    for row in rows:
        body += f"<tr><td>{escape(row['loss_month'])}</td><td>{escape(row['product'])}</td><td>{row['claims']}</td>"
        body += (
            "".join(
                f"<td>{money(row[key])}</td>"
                for key in ["incurred", "paid", "outstanding", "net_paid"]
            )
            + "</tr>"
        )
    badges = "".join(
        f"<span>{escape(k.replace('_', ' '))} · {v}</span>"
        for k, v in sorted(record["reasons"].items())
    )
    raw = sum(a["rows"] for a in audit)
    accepted = sum(a["accepted"] for a in audit)
    return f"""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Claims close | Batch {audit[-1]["batch"]}</title>
<style>
body{{background:#f3f5f6;color:#12313a;margin:6vw auto;padding:0 4vw;max-width:1050px;font:16px system-ui}}
header,section{{display:flex;gap:14px;flex-wrap:wrap;justify-content:space-between}}
header{{letter-spacing:2px;font-size:13px;font-weight:700;color:#006957}}
h1{{font:normal 46px Georgia;margin:36px 0 8px}}p{{color:#49636a;line-height:1.6}}
section{{margin:34px auto}}article{{background:white;flex:1;padding:22px;border-top:4px solid #20927e}}
article:last-child{{background:#103b45;color:white}}strong{{display:block;font-size:25px;margin-top:12px}}
div{{overflow:auto}}table{{width:100%;border-collapse:collapse;white-space:nowrap;font-variant-numeric:tabular-nums}}
td,th{{padding:16px 10px;text-align:right;border-bottom:1px solid #d0dadb}}th{{font-size:14px}}
td:nth-child(-n+2),th:nth-child(-n+2){{text-align:left}}
span{{display:inline-block;padding:6px 12px;margin:0 8px 8px 0;background:#ffeacc;color:#824208;border-radius:6px}}
h2{{margin-top:42px;font-size:21px}}
</style><header>INSURANCE / FINANCE <b>BATCH {audit[-1]["batch"]} · RECONCILED</b></header>
<h1>Claims close</h1><p>Cumulative cash by month of loss · Synthetic portfolio · INR</p>
<section>{cards}</section>
<div><table><thead><tr><th>Loss month</th><th>Product at loss</th><th>Claims</th><th>Incurred</th><th>Paid</th><th>Outstanding</th><th>Net paid</th></tr></thead><tbody>{body}</tbody></table></div>
<h2>Source reconciliation</h2><p>{raw} rows received · {accepted} accepted · {raw - accepted} quarantined</p>
{badges}<p>Net paid deducts recoveries from gross payments. Outstanding is incurred less gross paid.
Amounts that cannot be parsed are excluded from monetary controls and retained in quarantine.</p></html>"""
