"""Run with: python3 -m unittest traffic_test. The bytes and zones here are made up."""

import unittest

import traffic

RATES = {"between-zones": {"usd": 0.02}, "gateway-endpoint": {"usd": 0}, "interface-endpoint": {"usd": 0.01}, "internet": {"usd": 0.1}}


def events(zones):
    """The same bytes, wherever the ends are."""
    ways = [("chat", "bookie", 100), ("bookie", "bookie-2", 200), ("chat", "kafka", 50), ("worker", "gateway", 40)]
    routes = [{"from": a, "to": b, "what": "x", "via": "private", "gb": gb, "from_zone_id": zones[a], "to_zone_id": zones[b]} for a, b, gb in ways]
    return routes + [
        {"from": "chat", "to": "ssm", "what": "x", "via": "interface-endpoint", "gb": 10},
        {"from": "chat", "to": "s3", "what": "x", "via": "gateway-endpoint", "gb": 500},
        {"from": "s3", "to": "operator", "what": "x", "via": "internet", "gb": 5},
    ]


NAMES = ("chat", "bookie", "bookie-2", "kafka", "worker", "gateway")
ONE = dict.fromkeys(NAMES, "fixture-A")
THREE = {**ONE, "bookie": "fixture-B", "bookie-2": "fixture-C"}


class Price(unittest.TestCase):
    def test_one_zone_drops_only_what_goes_between_zones(self):
        three, missing_three = traffic.price(events(THREE), RATES)
        one, missing_one = traffic.price(events(ONE), RATES)
        self.assertEqual((missing_three, missing_one), ([], []))
        self.assertEqual([r["gb"] for r in three], [r["gb"] for r in one])  # the same bytes
        self.assertAlmostEqual(sum(r["usd"] for r in three), 300 * 0.02 + 10 * 0.01 + 5 * 0.1)
        self.assertAlmostEqual(sum(r["usd"] for r in one), 10 * 0.01 + 5 * 0.1)
        for a, b in zip(three, one):
            if a["via"] != "private":
                self.assertEqual(a, b)  # an endpoint costs its GB in the same zone too

    def test_refuses_what_nobody_has_priced(self):
        for name, change, why in (
            ("no rate", {"via": "interface-endpoint", "rate": "nlb"}, "no price for nlb"),
            ("a rate that is not known", {"via": "requests"}, "no price for requests"),
            ("a route that nobody knows", {"via": "peering"}, "nobody knows the route 'peering'"),
            ("no zone", {"to_zone_id": None}, "nobody knows the zones"),
            ("paid bytes that nobody has measured", {"to_zone_id": "fixture-B", "gb": None}, "nobody has measured"),
        ):
            with self.subTest(name):
                rows, missing = traffic.price([{**events(ONE)[0], **change}], RATES)
                self.assertIn(why, missing[0])
                self.assertIsNone(rows[0]["usd"])  # not 0

    def test_free_bytes_need_not_be_measured(self):
        rows, missing = traffic.price([{**events(ONE)[0], "gb": None}], RATES)
        self.assertEqual((rows[0]["usd"], missing), (0, []))

    def test_refuses_to_count_twice(self):
        with self.assertRaisesRegex(ValueError, "counted twice"):
            traffic.price(events(ONE) + events(ONE)[:1], RATES)


class Plan(unittest.TestCase):
    def setUp(self):
        self.plan, self.prices = traffic.read("traffic.json"), traffic.read("prices.json")
        self.lines = {line["id"]: line for line in self.prices["lines"]}

    def test_what_is_not_known_yet(self):
        """If you have found a price, write it into traffic.json and change this test."""
        _, missing = traffic.price(traffic.in_one_zone(self.plan["routes"], "fixture-A"), self.plan["rates"])
        self.assertEqual([m.split(":")[0] for m in missing], ["no price for interface-endpoint", "no price for kms-requests"])

    def test_agrees_with_prices_json(self):
        rates = self.plan["rates"]
        for r in self.plan["routes"]:
            if "line" in r:  # both profiles play the same plan
                self.assertEqual({r["gb"]}, set(self.lines[r["line"]]["quantity"].values()))
                self.assertEqual(rates[r["via"]]["usd"], self.lines[r["line"]]["price"])
        paid = [r for r in self.plan["routes"] if (rates.get(r["via"]) or {}).get("usd")]
        self.assertTrue(all("line" in r for r in paid), "a paid route needs its line in prices.json")
        self.assertEqual(self.prices["bk300"]["use"], self.prices["bk200"]["use"])

    def test_every_part_of_the_fleet_is_in_it(self):
        ends = " ".join(r["from"] + " " + r["to"] for r in self.plan["routes"])
        for name in ("workers", "gateway", "app servers", "bookies", "kafka", "media", "control", "valkey", "postgres", "s3"):
            self.assertIn(name, ends)


if __name__ == "__main__":
    unittest.main()
