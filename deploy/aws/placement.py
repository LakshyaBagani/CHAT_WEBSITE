"""Checks that all machines of a run are the right ones, in the one zone, and not too many.
Asks nobody: up.sh gives it what Terraform plans and what AWS answers.

    placement.py planned <inventory>                       before anything is made
    placement.py real <inventory> <instances> <subnets>    after it, before any load
        --account <12 digits> --zone <name> --zone-id <id> --free <vCPUs>
        --profile <bk300 or bk200>

<inventory> is the output of that name of the stack. <instances> and <subnets> are
the answers of "aws ec2 describe-instances" and "describe-subnets" as they are. It
ends with 1 and names everything that is wrong. It repairs nothing.
"""

import argparse
import ipaddress
import json
import sys
from collections import Counter

REGION = "ap-south-1"
MOST_VCPUS = 300  # of all machines of a run. The owner has set it, and nothing may raise it
FLEETS = {
    "bk300": {"app": 44, "bookie": 6, "kafka": 5, "media": 4, "workers": 10, "control": 1},
    "bk200": {"app": 23, "bookie": 6, "kafka": 3, "media": 4, "workers": 10, "control": 1},
}
OTHER_CORES = {"kafka": 8}  # all others have 4
CORES = {"large": 2, "xlarge": 4, "2xlarge": 8}  # of a machine type, by its size
PROJECT = "chat-load-test"


def check(rows, account, zone_id, profile, free=None):
    """All that is wrong with a list of machines. free: the vCPUs that the account
    may still use before the start; None once the machines are there."""
    fleet = FLEETS[profile]
    need = sum(n * OTHER_CORES.get(role, 4) for role, n in fleet.items())
    if not account or not zone_id:
        return ["nobody has said which account and which zone"]
    wrong = []
    there = sum(r["cores"] or 0 for r in rows)
    if max(need, there) > MOST_VCPUS:
        wrong.append(f"{max(need, there)} vCPUs, and the most for a run is {MOST_VCPUS}")
    if free is not None and free < need:
        wrong.append(f"the account may start machines with {free:g} vCPUs, and this needs {need}")
    if len(rows) != sum(fleet.values()):
        wrong.append(f"{len(rows)} machines and not {sum(fleet.values())}")
    for what in ("id", "ip"):
        twice = [value for value, n in Counter(r[what] for r in rows).items() if n > 1 or not value]
        if twice:
            wrong.append(f"the {what} {twice[0] or '(empty)'} is there more than once, or is empty")
    kinds = Counter(r["role"] for r in rows)
    wrong += [f"{kinds[role]} machines for {role} and not {fleet.get(role, 0)}" for role in sorted({*kinds, *fleet}) if kinds[role] != fleet.get(role, 0)]
    for r in rows:
        for what, want in (("account", account), ("region", REGION), ("zone_id", zone_id), ("subnet_zone_id", zone_id), ("cores", OTHER_CORES.get(r["role"], 4)), ("private", True)):
            if r[what] != want:
                wrong.append(f"{r['id']} ({r['role']}): {what} is {r[what]!r} and not {want!r}")
    return wrong


def private(address, public, kind):
    """Only the control host has a public address: the operator logs in there, and no
    message goes over it."""
    return ipaddress.ip_address(address).is_private and (not public or kind == "control")


def of_plan(inventory, account, zone):
    return [
        {
            "id": n["name"], "role": n["cluster"], "account": account, "region": n["zone"][:-1],
            "zone_id": n["zone_id"], "subnet_zone_id": n["zone_id"] if n["zone"] == zone else n["zone"],
            "cores": CORES.get(n["type"].split(".")[1]), "ip": n["ip"], "private": private(n["ip"], n["public"], n["cluster"]),
        }
        for n in inventory
    ]  # fmt: skip


def of_aws(inventory, instances, subnets, zone):
    """The machines as EC2 shows them. The zone comes from two answers: that of the
    machine and that of its subnet. What Terraform believes counts only for what a
    machine is for."""
    planned = {f"{PROJECT}-{n['name']}": n for n in inventory}
    nets, rows = {s["SubnetId"]: s for s in subnets["Subnets"]}, []
    for group in instances["Reservations"]:
        for i in group["Instances"]:
            tags = {t["Key"]: t["Value"] for t in i.get("Tags", [])}
            plan, net = planned.get(tags.get("Name"), {}), nets.get(i.get("SubnetId"), {})
            kind, place, cpu = plan.get("cluster", "unknown"), i["Placement"], i.get("CpuOptions", {})
            address, name = i.get("PrivateIpAddress", ""), place["AvailabilityZone"]
            # Older answers have only the name of the zone. The subnet says which id that is.
            by_name = {s["AvailabilityZone"]: s["AvailabilityZoneId"] for s in subnets["Subnets"]}
            rows.append({
                "id": i["InstanceId"], "role": kind, "account": group["OwnerId"], "region": name[:-1],
                "zone_id": place.get("AvailabilityZoneId") or by_name.get(name) if name == zone else name,
                "subnet_zone_id": net.get("AvailabilityZoneId"), "cores": cpu.get("CoreCount", 0) * cpu.get("ThreadsPerCore", 0),
                "ip": address, "private": address == plan.get("ip") and private(address, i.get("PublicIpAddress"), kind),
            })  # fmt: skip
    return rows


def read(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("what", choices=("planned", "real"))
    p.add_argument("files", nargs="+")
    for name in ("account", "zone", "zone-id"):
        p.add_argument(f"--{name}", required=True)
    p.add_argument("--free", type=float)
    p.add_argument("--profile", choices=sorted(FLEETS), required=True)
    o = p.parse_args()
    if len(o.files) != (1 if o.what == "planned" else 3):
        p.error("wrong number of files")
    if o.what == "planned" and o.free is None:
        p.error("--free is missing: how many vCPUs the account may still use")
    files = [read(f) for f in o.files]
    rows = of_plan(files[0], o.account, o.zone) if o.what == "planned" else of_aws(*files, o.zone)
    wrong = check(rows, o.account, o.zone_id, o.profile, o.free)
    for line in wrong:
        print(line, file=sys.stderr)
    if wrong:
        sys.exit(1)
    print(f"{len(rows)} machines, {sum(r['cores'] for r in rows)} vCPUs, all in {o.zone} ({o.zone_id})")


if __name__ == "__main__":
    main()
