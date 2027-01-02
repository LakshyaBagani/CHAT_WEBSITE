"""What the bytes of a run cost, route by route. Asks nobody and needs no account.

    traffic.py    every route of traffic.json with its fee and what is not known.
                  Ends with 1 if something that costs has no price.

A route is {from, to, via, gb} and, for private ones, the zones of both ends.
"""

import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
FREE = "free"
KINDS = ("private", "gateway-endpoint", "interface-endpoint", "internet", "internet-in", "requests")


class Unpriced(ValueError):
    """Something costs money, and nobody has said how much."""


def rate_of(route):
    """The name of the rate for a route. A private address in the same zone is free;
    everything else has a rate, even if that is 0."""
    if route["via"] not in KINDS:
        raise Unpriced(f"nobody knows the route {route['via']!r} from {route['from']} to {route['to']}")
    if route["via"] != "private":
        return route.get("rate", route["via"])
    ends = route.get("from_zone_id"), route.get("to_zone_id")
    if not all(ends):
        raise Unpriced(f"nobody knows the zones of {route['from']} and {route['to']}")
    return FREE if ends[0] == ends[1] else "between-zones"


def price(routes, rates):
    """The routes with their fees before tax. It refuses a route that is there twice, and
    says which price or number is missing."""
    seen, rows, missing = set(), [], []
    for r in routes:
        name = (r["from"], r["to"], r["what"], r.get("from_zone_id"), r.get("to_zone_id"))
        if name in seen:
            raise ValueError(f"counted twice: {name}")
        seen.add(name)
        try:
            rate = rate_of(r)
            usd = 0 if rate == FREE else rates.get(rate, {}).get("usd")
            if usd is None:
                raise Unpriced(f"no price for {rate}: {r['from']} to {r['to']}, {r['what']}")
            if usd and r["gb"] is None:
                raise Unpriced(f"nobody has measured {r['from']} to {r['to']}, {r['what']}, and it costs {usd} a GB")
            rows.append({**r, "rate": rate, "usd_per_gb": usd, "usd": usd * (r["gb"] or 0)})
        except Unpriced as e:
            missing.append(str(e))
            rows.append({**r, "rate": "NOT KNOWN", "usd_per_gb": None, "usd": None})
    return rows, missing


def in_one_zone(routes, zone_id):
    return [{**r, "from_zone_id": zone_id, "to_zone_id": zone_id} if r["via"] == "private" else r for r in routes]


def read(name):
    with open(os.path.join(HERE, name), encoding="utf-8") as f:
        return json.load(f)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--zone-id", default="(the one zone)")
    o = p.parse_args()
    plan = read("traffic.json")
    rows, missing = price(in_one_zone(plan["routes"], o.zone_id), plan["rates"])
    print("| From | To | What | Zone ids | Route | GB | USD a GB | Fee before tax | In prices.json |\n|---|---|---|---|---|---|---|---|---|")
    for r in rows:
        zones = f"{r['from_zone_id']} → {r['to_zone_id']}" if r["via"] == "private" else "region"
        gb = "not measured" if r["gb"] is None else f"{r['gb']:g}"
        usd = ("NOT KNOWN",) * 2 if r["usd"] is None else (f"{r['usd_per_gb']:g}", f"{r['usd']:.2f}")
        print(f"| {r['from']} | {r['to']} | {r['what']} | {zones} | {r['via']} | {gb} | {usd[0]} | {usd[1]} | {r.get('line', '')} |")
    print("\n" + "\n".join(f"- {x}" for x in plan["absent"]))
    if missing:
        print("\nNOT KNOWN, so nobody can approve the cost yet:\n" + "\n".join(f"  {x}" for x in missing), file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
