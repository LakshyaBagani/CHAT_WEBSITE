"""Run with: python3 -m unittest placement_test. All names and ids are made up."""

import copy
import unittest
from unittest import mock

import placement

ACCOUNT, ZONE, ZONE_ID = "123456789012", "ap-south-1x", "fixture-A"
NETS = {"control": 0, "media": 2, "workers": 2}
SIZES = {"bk300": (70, 300), "bk200": (47, 200)}


def inventory(profile):
    """As the output of the stack."""
    list_, at = [], {}
    for role, count in placement.FLEETS[profile].items():
        net = NETS.get(role, 1)
        for i in range(count):
            at[net] = at.get(net, 10) + 1
            list_.append({
                "name": f"{role}-{i}", "cluster": role, "type": "m7g.2xlarge" if role == "kafka" else "c7g.xlarge",
                "zone": ZONE, "zone_id": ZONE_ID, "ip": f"10.0.{net}.{at[net]}", "public": role == "control",
            })  # fmt: skip
    return list_


def answers(planned):
    """What AWS says about it."""
    machines = [
        {
            "InstanceId": f"i-{n['name']}", "SubnetId": f"subnet-{n['ip'].split('.')[2]}", "PrivateIpAddress": n["ip"],
            "Placement": {"AvailabilityZone": ZONE}, "CpuOptions": {"CoreCount": placement.CORES[n["type"].split(".")[1]], "ThreadsPerCore": 1},
            "Tags": [{"Key": "Name", "Value": f"chat-load-test-{n['name']}"}],
            **({"PublicIpAddress": "203.0.113.9"} if n["public"] else {}),
        }
        for n in planned
    ]  # fmt: skip
    subnets = [{"SubnetId": f"subnet-{i}", "AvailabilityZone": ZONE, "AvailabilityZoneId": ZONE_ID} for i in range(3)]
    return {"Reservations": [{"OwnerId": ACCOUNT, "Instances": machines}]}, {"Subnets": subnets}


class Rows(unittest.TestCase):
    def setUp(self):
        self.rows = placement.of_plan(inventory("bk300"), ACCOUNT, ZONE)

    def test_the_planned_fleets(self):
        for profile, (machines, vcpus) in SIZES.items():
            with self.subTest(profile):
                rows = placement.of_plan(inventory(profile), ACCOUNT, ZONE)
                self.assertEqual(placement.check(rows, ACCOUNT, ZONE_ID, profile, vcpus), [])
                self.assertEqual((len(rows), sum(r["cores"] for r in rows)), (machines, vcpus))

    def test_refuses(self):
        rows, last = self.rows, self.rows[-1]
        kafka = next(i for i, r in enumerate(rows) if r["role"] == "kafka")
        cases = {
            "200 vCPUs": (rows, 200, "this needs 300"),
            "299 vCPUs": (rows, 299, "this needs 300"),
            "a machine is missing": (rows[:-1], 300, "69 machines"),
            "a machine too many": (rows + [{**last, "id": "one-more", "ip": "10.0.0.99"}], 400, "304 vCPUs, and the most for a run is 300"),
            "one is there twice": (rows + [rows[0]], 300, "more than once"),
            "a small broker": ([*rows[:kafka], {**rows[kafka], "cores": 4}, *rows[kafka + 1:]], 300, "cores is 4 and not 8"),
            "a bookie is missing": ([r for r in rows if r["id"] != "bookie-0"], 300, "5 machines for bookie and not 6"),
        }
        for change, why in (
            ({"zone_id": "fixture-B"}, "zone_id is 'fixture-B'"), ({"subnet_zone_id": "fixture-B"}, "subnet_zone_id is 'fixture-B'"),
            ({"zone_id": ""}, "zone_id is ''"), ({"zone_id": None}, "zone_id is None"), ({"private": False}, "private is False"),
            ({"cores": 2}, "cores is 2"), ({"cores": None}, "cores is None"), ({"account": "different"}, "account is 'different'"), ({"region": "ap-southeast-2"}, "region is"),
            ({"role": "app"}, "45 machines for app"), ({"role": "spare"}, "1 machines for spare"),
            ({"id": rows[0]["id"]}, "more than once"), ({"ip": rows[0]["ip"]}, "more than once"), ({"id": ""}, "or is empty"),
        ):  # fmt: skip
            cases[str(change)] = (rows[:-1] + [{**last, **change}], 300, why)
        for name, (list_, free, why) in cases.items():
            with self.subTest(name):
                self.assertIn(why, "\n".join(placement.check(list_, ACCOUNT, ZONE_ID, "bk300", free)))

    def test_the_other_fleet_is_not_this_one(self):
        rows = placement.of_plan(inventory("bk200"), ACCOUNT, ZONE)
        self.assertIn("23 machines for app and not 44", "\n".join(placement.check(rows, ACCOUNT, ZONE_ID, "bk300", 300)))

    def test_a_larger_fleet_is_refused_even_if_it_is_written_here(self):
        """Somebody could change the table, and the account could have room."""
        larger = {"bk300": {**placement.FLEETS["bk300"], "app": 45}}
        with mock.patch.dict(placement.FLEETS, larger):
            rows = placement.of_plan(inventory("bk300"), ACCOUNT, ZONE)
            self.assertEqual(placement.check(rows, ACCOUNT, ZONE_ID, "bk300", 1000), ["304 vCPUs, and the most for a run is 300"])

    def test_needs_an_account_and_a_zone(self):
        for account, zone_id in (("", ZONE_ID), (ACCOUNT, ""), (ACCOUNT, None)):
            self.assertTrue(placement.check(self.rows, account, zone_id, "bk300", 300))


class Aws(unittest.TestCase):
    def wrong(self, change=lambda machines, subnets: None, profile="bk300"):
        planned = inventory(profile)
        instances, subnets = copy.deepcopy(answers(planned))
        change(instances["Reservations"][0]["Instances"], subnets["Subnets"])
        return "\n".join(placement.check(placement.of_aws(planned, instances, subnets, ZONE), ACCOUNT, ZONE_ID, profile))

    def test_what_aws_says(self):
        for profile in SIZES:
            self.assertEqual(self.wrong(profile=profile), "")

    def test_refuses(self):
        for name, change, why in (
            ("a machine in another zone", lambda m, s: m[3].update(Placement={"AvailabilityZone": "ap-south-1y"}), "zone_id is 'ap-south-1y'"),
            ("the id says something else", lambda m, s: m[3]["Placement"].update(AvailabilityZoneId="fixture-B"), "zone_id is 'fixture-B'"),
            ("a subnet in another zone", lambda m, s: s[1].update(AvailabilityZoneId="fixture-B"), "subnet_zone_id is 'fixture-B'"),
            ("a subnet nobody knows", lambda m, s: m[3].update(SubnetId="subnet-9"), "subnet_zone_id is None"),
            ("a machine that was not planned", lambda m, s: m[3].update(Tags=[]), "1 machines for unknown"),
            ("a worker with a public address", lambda m, s: m[-2].update(PublicIpAddress="203.0.113.10"), "private is False"),
            ("another private address", lambda m, s: m[3].update(PrivateIpAddress="10.0.1.200"), "private is False"),
            ("one is missing", lambda m, s: m.pop(), "69 machines"),
            ("fewer processors", lambda m, s: m[3].update(CpuOptions={"CoreCount": 2, "ThreadsPerCore": 1}), "cores is 2"),
            ("more processors", lambda m, s: m[3].update(CpuOptions={"CoreCount": 8, "ThreadsPerCore": 1}), "304 vCPUs"),
        ):
            with self.subTest(name):
                self.assertIn(why, self.wrong(change))


if __name__ == "__main__":
    unittest.main()
