"""The dead-man switch of the load test.

From the expiry time on, EventBridge Scheduler starts this every 5 minutes. It
deletes what is billed by the hour: EC2 instances, volumes that nobody uses,
elastic addresses, endpoints, RDS instances and ElastiCache groups. What cannot be deleted
yet is tried again 5 minutes later.

It touches a thing only if the thing has BOTH tags, the project and the exact
run. The IAM policy in main.tf demands the same, so a mistake here is refused.

The buckets are left alone on purpose: they hold the evidence, cost next to
nothing, and have rules of their own that empty them after days.

The event {"mode": "delete"} deletes. Every other event only lists.
"""

import json
import os


def is_ours(tags, project, run_id):
    found = {tag["Key"]: tag["Value"] for tag in tags or []}
    return found.get("project") == project and found.get("run_id") == run_id


class Instances:
    kind = "instances"

    def __init__(self, ec2):
        self.ec2 = ec2

    def find(self, ours, filters):
        for page in self.ec2.get_paginator("describe_instances").paginate(Filters=filters):
            for reservation in page["Reservations"]:
                for i in reservation["Instances"]:
                    if ours(i.get("Tags")) and i["State"]["Name"] not in ("shutting-down", "terminated"):
                        yield i["InstanceId"]

    def delete(self, instance):
        self.ec2.terminate_instances(InstanceIds=[instance])


class Volumes:
    """Only volumes that are not attached. The others go with their instance."""

    kind = "volumes"

    def __init__(self, ec2):
        self.ec2 = ec2

    def find(self, ours, filters):
        for page in self.ec2.get_paginator("describe_volumes").paginate(Filters=filters):
            for v in page["Volumes"]:
                if ours(v.get("Tags")) and v["State"] == "available":
                    yield v["VolumeId"]

    def delete(self, volume):
        self.ec2.delete_volume(VolumeId=volume)


class Addresses:
    kind = "addresses"

    def __init__(self, ec2):
        self.ec2 = ec2

    def find(self, ours, filters):
        for a in self.ec2.describe_addresses(Filters=filters)["Addresses"]:
            if ours(a.get("Tags")):
                yield a["AllocationId"]

    def delete(self, address):
        self.ec2.release_address(AllocationId=address)


class Endpoints:
    """Only those with a network card. The one for S3 is free, and the machines
    need it until they are gone."""

    kind = "endpoints"

    def __init__(self, ec2):
        self.ec2 = ec2

    def find(self, ours, filters):
        for page in self.ec2.get_paginator("describe_vpc_endpoints").paginate(Filters=filters):
            for e in page["VpcEndpoints"]:
                if ours(e.get("Tags")) and e["VpcEndpointType"] == "Interface" and e["State"].lower() not in ("deleting", "deleted"):
                    yield e["VpcEndpointId"]

    def delete(self, endpoint):
        # A refusal is in the answer, and not an exception.
        failed = self.ec2.delete_vpc_endpoints(VpcEndpointIds=[endpoint]).get("Unsuccessful")
        if failed:
            raise RuntimeError(failed[0]["Error"]["Message"])


class Databases:
    kind = "databases"

    def __init__(self, rds):
        self.rds = rds

    def find(self, ours, _):
        for page in self.rds.get_paginator("describe_db_instances").paginate():
            for d in page["DBInstances"]:
                if ours(d.get("TagList")) and d["DBInstanceStatus"] != "deleting":
                    yield d["DBInstanceIdentifier"]

    def delete(self, database):
        # Our database has no backups. To delete them too can need a right of its own,
        # and without a backup there is nothing whose tags could give it.
        for backups in (False, True):
            try:
                return self.rds.delete_db_instance(
                    DBInstanceIdentifier=database, SkipFinalSnapshot=True, DeleteAutomatedBackups=backups
                )
            except Exception:
                if backups:
                    raise


class Caches:
    kind = "caches"

    def __init__(self, elasticache):
        self.elasticache = elasticache

    def find(self, ours, _):
        for page in self.elasticache.get_paginator("describe_replication_groups").paginate():
            for group in page["ReplicationGroups"]:
                if group["Status"] == "deleting":
                    continue
                # The list has no tags. A group that is just being made may
                # refuse this question: then it waits for the next round.
                answer = self.elasticache.list_tags_for_resource(ResourceName=group["ARN"])
                if ours(answer["TagList"]):
                    yield group["ReplicationGroupId"]

    def delete(self, group):
        self.elasticache.delete_replication_group(ReplicationGroupId=group, RetainPrimaryCluster=False)


def sweep(kinds, project, run_id, delete):
    """Lists everything of the run and, if delete is set, deletes it.

    A failure never stops the rest: it is reported, and the next round repeats.
    """
    if not project or not run_id:
        raise ValueError("both tags are needed")
    filters = [
        {"Name": "tag:project", "Values": [project]},
        {"Name": "tag:run_id", "Values": [run_id]},
    ]

    def ours(tags):
        return is_ours(tags, project, run_id)

    report = {"project": project, "run_id": run_id, "found": {}, "deleted": {}, "errors": []}
    for kind in kinds:
        found, deleted = [], []
        try:
            for name in kind.find(ours, filters):
                found.append(name)
        except Exception as error:  # the other kinds must still go
            report["errors"].append(f"{kind.kind}: {error}")
        for name in found if delete else []:
            try:
                kind.delete(name)
                deleted.append(name)
            except Exception as error:
                report["errors"].append(f"{kind.kind} {name}: {error}")
        report["found"][kind.kind] = found
        report["deleted"][kind.kind] = deleted
    return report


def handler(event, _):
    import boto3  # is part of Lambda, and the tests do not need it

    ec2 = boto3.client("ec2")
    kinds = [
        Instances(ec2),
        Databases(boto3.client("rds")),
        Caches(boto3.client("elasticache")),
        Volumes(ec2),
        Addresses(ec2),
        Endpoints(ec2),
    ]
    delete = isinstance(event, dict) and event.get("mode") == "delete"
    report = sweep(kinds, os.environ["PROJECT"], os.environ["RUN_ID"], delete)
    report["expires_at"] = os.environ["EXPIRES_AT"]
    print(json.dumps(report))
    return report
