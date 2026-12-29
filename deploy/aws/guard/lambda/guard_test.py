"""Run with: python3 -m unittest discover -s lambda -p '*_test.py'"""

import unittest

import guard

PROJECT, RUN = "chat-load-test", "r12261530"


def tags(project=PROJECT, run=RUN, **more):
    pairs = {"project": project, "run_id": run, **more}
    return [{"Key": k, "Value": v} for k, v in pairs.items() if v is not None]


class Pages:
    """A paginator with one thing on each page."""

    def __init__(self, page, things):
        self.page, self.things = page, things

    def paginate(self, **_):
        for thing in list(self.things):
            yield self.page(thing)


class FakeEC2:
    """Ignores the filters on purpose: the code must look at the tags itself."""

    def __init__(self, instances=(), volumes=(), addresses=(), stuck=(), endpoints=()):
        self.instances = {i: {"InstanceId": i, "State": {"Name": s}, "Tags": t} for i, s, t in instances}
        self.volumes = {v: {"VolumeId": v, "State": s, "Tags": t} for v, s, t in volumes}
        self.addresses = {a: {"AllocationId": a, "Tags": t} for a, t in addresses}
        self.endpoints = {e: {"VpcEndpointId": e, "VpcEndpointType": k, "State": "available", "Tags": t} for e, k, t in endpoints}
        self.stuck = set(stuck)

    def get_paginator(self, name):
        if name == "describe_instances":
            return Pages(lambda i: {"Reservations": [{"Instances": [i]}]}, self.instances.values())
        if name == "describe_volumes":
            return Pages(lambda v: {"Volumes": [v]}, self.volumes.values())
        if name == "describe_vpc_endpoints":
            return Pages(lambda e: {"VpcEndpoints": [e]}, self.endpoints.values())
        raise AssertionError(name)

    def describe_addresses(self, Filters):
        return {"Addresses": list(self.addresses.values())}

    def terminate_instances(self, InstanceIds):
        for i in InstanceIds:
            if i in self.stuck:
                raise RuntimeError("OperationNotPermitted")
            self.instances[i]["State"]["Name"] = "shutting-down"

    def delete_volume(self, VolumeId):
        del self.volumes[VolumeId]

    def release_address(self, AllocationId):
        del self.addresses[AllocationId]


    def delete_vpc_endpoints(self, VpcEndpointIds):
        for e in VpcEndpointIds:
            if e in self.stuck:
                return {"Unsuccessful": [{"ResourceId": e, "Error": {"Message": "not now"}}]}
            self.endpoints[e]["State"] = "deleting"
        return {"Unsuccessful": []}


class FakeRDS:
    def __init__(self, databases=(), refuses=()):
        self.refuses = refuses  # values of DeleteAutomatedBackups
        self.databases = {
            d: {"DBInstanceIdentifier": d, "DBInstanceStatus": s, "TagList": t} for d, s, t in databases
        }
        self.requests = []

    def get_paginator(self, name):
        assert name == "describe_db_instances"
        return Pages(lambda d: {"DBInstances": [d]}, self.databases.values())

    def delete_db_instance(self, **request):
        self.requests.append(request)
        if request["DeleteAutomatedBackups"] in self.refuses:
            raise RuntimeError("AccessDenied")
        self.databases[request["DBInstanceIdentifier"]]["DBInstanceStatus"] = "deleting"


class FakeElastiCache:
    def __init__(self, groups=()):
        self.groups = {
            g: {"ReplicationGroupId": g, "ARN": "arn:" + g, "Status": s, "tags": t} for g, s, t in groups
        }
        self.requests = []

    def get_paginator(self, name):
        assert name == "describe_replication_groups"
        return Pages(lambda g: {"ReplicationGroups": [g]}, self.groups.values())

    def list_tags_for_resource(self, ResourceName):
        group = self.groups[ResourceName.removeprefix("arn:")]
        if group["Status"] == "creating":
            raise RuntimeError("InvalidReplicationGroupState")
        return {"TagList": group["tags"]}

    def delete_replication_group(self, **request):
        self.requests.append(request)
        self.groups[request["ReplicationGroupId"]]["Status"] = "deleting"


def kinds(ec2=None, rds=None, cache=None):
    ec2 = ec2 or FakeEC2()
    return [
        guard.Instances(ec2),
        guard.Databases(rds or FakeRDS()),
        guard.Caches(cache or FakeElastiCache()),
        guard.Volumes(ec2),
        guard.Addresses(ec2),
        guard.Endpoints(ec2),
    ]


class IsOurs(unittest.TestCase):
    def test_needs_both_tags_exactly(self):
        cases = [
            (tags(), True),
            (tags(name="app-1", expires_at="2026-12-26T18:00:00Z"), True),
            (tags(run=None), False),
            (tags(project=None), False),
            (tags(run="r12261531"), False),
            (tags(run=RUN + "0"), False),
            (tags(run=RUN.upper()), False),
            (tags(project="chat"), False),
            ([{"Key": "Project", "Value": PROJECT}, {"Key": "run_id", "Value": RUN}], False),
            ([], False),
            (None, False),
        ]
        for given, want in cases:
            with self.subTest(given=given):
                self.assertEqual(guard.is_ours(given, PROJECT, RUN), want)


class Sweep(unittest.TestCase):
    def test_deletes_the_run_and_nothing_else(self):
        ec2 = FakeEC2(
            instances=[
                ("i-app", "running", tags()),
                ("i-new", "pending", tags()),
                ("i-off", "stopped", tags()),
                ("i-gone", "terminated", tags()),
                ("i-going", "shutting-down", tags()),
                ("i-old-run", "running", tags(run="r1")),
                ("i-other", "running", tags(project="shop")),
                ("i-bare", "running", None),
            ],
            volumes=[
                ("vol-free", "available", tags()),
                ("vol-used", "in-use", tags()),
                ("vol-other", "available", tags(project=None)),
            ],
            addresses=[("eip-ours", tags()), ("eip-other", [])],
        )
        rds = FakeRDS([("db", "available", tags()), ("db-other", "available", []), ("db-going", "deleting", tags())])
        cache = FakeElastiCache([("kv", "available", tags()), ("kv-other", "available", tags(run=None))])

        report = guard.sweep(kinds(ec2, rds, cache), PROJECT, RUN, delete=True)

        self.assertEqual(report["errors"], [])
        self.assertEqual(
            report["deleted"],
            {
                "instances": ["i-app", "i-new", "i-off"],
                "databases": ["db"],
                "caches": ["kv"],
                "volumes": ["vol-free"],
                "addresses": ["eip-ours"],
                "endpoints": [],
            },
        )
        self.assertEqual(
            rds.requests,
            [{"DBInstanceIdentifier": "db", "SkipFinalSnapshot": True, "DeleteAutomatedBackups": False}],
        )
        self.assertEqual(cache.requests, [{"ReplicationGroupId": "kv", "RetainPrimaryCluster": False}])
        self.assertEqual(ec2.instances["i-old-run"]["State"]["Name"], "running")
        self.assertEqual(set(ec2.volumes), {"vol-used", "vol-other"})
        self.assertEqual(set(ec2.addresses), {"eip-other"})

    def test_a_database_goes_with_or_without_the_right_to_delete_backups(self):
        for refuses, deleted, tries in (((True,), ["db"], 1), ((False,), ["db"], 2), ((False, True), [], 2)):
            rds = FakeRDS([("db", "available", tags())], refuses)
            report = guard.sweep(kinds(FakeEC2(), rds), PROJECT, RUN, delete=True)
            self.assertEqual((report["deleted"]["databases"], len(rds.requests)), (deleted, tries))
            self.assertEqual(len(report["errors"]), 0 if deleted else 1)

    def test_deletes_the_largest_fleet_in_one_round(self):
        ec2 = FakeEC2(instances=[(f"i-{n}", "running", tags()) for n in range(46)])
        report = guard.sweep(kinds(ec2), PROJECT, RUN, delete=True)
        self.assertEqual((len(report["deleted"]["instances"]), report["errors"]), (46, []))
        self.assertFalse(any(guard.sweep(kinds(ec2), PROJECT, RUN, delete=True)["found"].values()))

    def test_listing_deletes_nothing(self):
        ec2 = FakeEC2(instances=[("i-app", "running", tags())], volumes=[("vol", "available", tags())])
        rds = FakeRDS([("db", "available", tags())])
        report = guard.sweep(kinds(ec2, rds), PROJECT, RUN, delete=False)
        self.assertEqual(report["found"]["instances"], ["i-app"])
        self.assertEqual(report["found"]["databases"], ["db"])
        self.assertFalse(any(report["deleted"].values()))
        self.assertEqual(ec2.instances["i-app"]["State"]["Name"], "running")
        self.assertIn("vol", ec2.volumes)
        self.assertEqual(rds.requests, [])

    def test_a_failure_does_not_stop_the_rest_and_is_repeated(self):
        ec2 = FakeEC2(
            instances=[("i-1", "running", tags()), ("i-2", "running", tags())],
            volumes=[("vol", "available", tags())],
            stuck=["i-1"],
        )
        rds = FakeRDS([("db", "available", tags())])
        cache = FakeElastiCache([("kv", "creating", tags())])

        first = guard.sweep(kinds(ec2, rds, cache), PROJECT, RUN, delete=True)
        self.assertEqual(first["deleted"]["instances"], ["i-2"])
        self.assertEqual(first["deleted"]["databases"], ["db"])
        self.assertEqual(first["deleted"]["volumes"], ["vol"])
        self.assertEqual(first["deleted"]["caches"], [])
        self.assertEqual(len(first["errors"]), 2)

        ec2.stuck.clear()
        cache.groups["kv"]["Status"] = "available"
        second = guard.sweep(kinds(ec2, rds, cache), PROJECT, RUN, delete=True)
        self.assertEqual(second["errors"], [])
        self.assertEqual(second["deleted"]["instances"], ["i-1"])
        self.assertEqual(second["deleted"]["caches"], ["kv"])

        third = guard.sweep(kinds(ec2, rds, cache), PROJECT, RUN, delete=True)
        self.assertFalse(any(third["found"].values()), third)

    def test_deletes_the_endpoints_that_cost_money(self):
        ec2 = FakeEC2(
            endpoints=[("ssm", "Interface", tags()), ("s3", "Gateway", tags()), ("other", "Interface", tags(run="r01010000"))], stuck=["ssm"]
        )
        first = guard.sweep(kinds(ec2), PROJECT, RUN, delete=True)
        self.assertEqual((first["found"]["endpoints"], first["errors"]), (["ssm"], ["endpoints ssm: not now"]))
        ec2.stuck.clear()
        self.assertEqual(guard.sweep(kinds(ec2), PROJECT, RUN, delete=True)["deleted"]["endpoints"], ["ssm"])
        self.assertEqual(guard.sweep(kinds(ec2), PROJECT, RUN, delete=True)["found"]["endpoints"], [])
        self.assertEqual([e["State"] for e in ec2.endpoints.values()], ["deleting", "available", "available"])

    def test_does_not_need_the_control_host(self):
        for state in ("running", "stopping", "stopped", "shutting-down", "terminated"):
            with self.subTest(control=state):
                ec2 = FakeEC2(
                    instances=[("i-control", state, tags(name="control")), ("i-app", "running", tags(name="app-1"))]
                )
                rds = FakeRDS([("db", "available", tags())])
                cache = FakeElastiCache([("kv", "available", tags())])
                report = guard.sweep(kinds(ec2, rds, cache), PROJECT, RUN, delete=True)
                self.assertEqual(report["errors"], [])
                self.assertIn("i-app", report["deleted"]["instances"])
                self.assertEqual((report["deleted"]["databases"], report["deleted"]["caches"]), (["db"], ["kv"]))
                self.assertIn(ec2.instances["i-control"]["State"]["Name"], ("shutting-down", "terminated"))

    def test_refuses_to_work_without_both_tags(self):
        for project, run in [("", RUN), (PROJECT, ""), (None, RUN), (PROJECT, None)]:
            with self.subTest(project=project, run=run), self.assertRaises(ValueError):
                guard.sweep(kinds(), project, run, delete=True)


if __name__ == "__main__":
    unittest.main()
