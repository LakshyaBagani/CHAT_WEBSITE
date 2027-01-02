# Which machines there are. Everything else follows from this file: the machines
# (nodes.tf), the bill (outputs.tf) and fleet.json, from which the machines work
# out their own settings (hosts/render.py).

locals {
  project = "chat-load-test"
  tags = {
    project    = local.project
    run_id     = var.run_id
    expires_at = var.expires_at
  }

  # The owner allows no more than this for a run, with the workers and the control host.
  # Nothing here may raise it: if the load does not fit, the software must get better.
  # placement.py, hosts/render.py and test/load/plan/fixed.go have the same number.
  most_vcpus = 300

  # Both play the same plan: 200,000 users and 10,000 messages a second. bk300 has all that
  # is allowed, bk200 what the account allowed on 29 December. Other sizes would be another
  # test, so no variable changes them. test/load/plan/fixed.go has the same numbers.
  #
  # One that is away and one that starts again would stop all writing of 4 bookies, so
  # there are 6.
  fleets = {
    bk300 = { app = 44, bookie = 6, kafka = 5, media = 4, worker = 10, vcpus = 300 }
    bk200 = { app = 23, bookie = 6, kafka = 3, media = 4, worker = 10, vcpus = 200 }
  }
  size = local.fleets[var.profile]

  redis_type = "cache.r7g.large"

  # Every machine has a system disk of 20 GB and 10 GB more for its logs.
  system_gb = 20
  logs_gb   = 10

  # 3000 IOPS and 125 MB/s are included in the price of every gp3 disk. Disks of one
  # machine must differ in size: that is how boot.sh tells them apart. The disk of the
  # control host is faster, because everybody waits for it in the last hour: the evidence
  # is written, sorted by the audit and copied.
  included = { iops = 3000, mbps = 125 }
  disks = {
    # An r7g.xlarge sustains 6000 IOPS for all its disks together: 5000 for the ledgers
    # leave 1000 for the journal, whose fsync every write waits for.
    bookie = [
      { mount = "/ledgers", gb = 200, iops = 5000, mbps = 125 },
      merge(local.included, { mount = "/journal", gb = 25 }),
    ]
    # Where a Chat server finds its messages again. It is a copy, which is made again
    # after the loss of the machine.
    app     = [merge(local.included, { mount = "/var/lib/chat-index", gb = 40 })]
    kafka   = [merge(local.included, { mount = "/var/lib/kafka", gb = 150 })]
    control = [merge(local.included, { mount = "/var/lib/load", gb = 200, mbps = 500, logs = true })]
  }

  # Each group is one line of the bill. "first" is the number of its first machine, "ip"
  # the last part of that machine's address. Every app server has the gateway, all
  # services and a bridge, and every worker has people who write and people who call.
  groups = {
    app     = { cluster = "app", first = 1, count = local.size.app, type = "c7g.xlarge", subnet = "servers", ip = 11 }
    bookie  = { cluster = "bookie", first = 1, count = local.size.bookie, type = "r7g.xlarge", subnet = "servers", ip = 61 }
    kafka   = { cluster = "kafka", first = 1, count = local.size.kafka, type = "m7g.2xlarge", subnet = "servers", ip = 71 }
    media   = { cluster = "media", first = 1, count = local.size.media, type = "c7g.xlarge", subnet = "test", ip = 11 }
    worker  = { cluster = "workers", first = 0, count = local.size.worker, type = "c7g.xlarge", subnet = "test", ip = 50 }
    control = { cluster = "control", first = 1, count = 1, type = "m7g.xlarge", subnet = "public", ip = 10 }
  }

  nodes = merge([
    for role, g in local.groups : {
      for i in range(g.count) : (role == "control" ? "control" : "${role}-${g.first + i}") => {
        role    = role
        cluster = g.cluster
        number  = g.first + i
        line    = "${role}/${g.type}"
        type    = g.type
        subnet  = g.subnet
        ip      = cidrhost(local.subnets[g.subnet], g.ip + i)
        disks   = lookup(local.disks, role, [])
      }
    }
  ]...)

  # Where all machines must be. Each of them compares it at its start with what AWS
  # says about itself (hosts/boot.sh), up.sh with what it finds after the start, and
  # the load tool before the first message. The id names the same place in every
  # account; the name does not.
  placement = { mode = "single_az", zone = var.zone, zone_id = var.zone_id }

  # What the machines may know about the fleet. There are no secrets in it.
  fleet = {
    run_id     = var.run_id
    profile    = var.profile
    vcpus      = local.all_vcpus
    expires_at = var.expires_at
    region     = var.region
    bucket     = var.artifact_bucket
    test_range = local.subnets.test
    # One for each app server. The users of a shard are in its ledgers, and nothing moves
    # them: the number stays as it is for the whole life of the cluster.
    shards = [for i in range(local.size.app) : "s${i}"]
    hosts = [
      for name, n in local.nodes : {
        name    = name
        role    = n.role
        cluster = n.cluster
        number  = n.number
        ip      = n.ip
        zone    = local.zones[n.subnet]
        zone_id = var.zone_id
        disks   = [for d in n.disks : { mount = d.mount, gb = d.gb }]
      }
    ]
    postgres     = { host = aws_db_instance.postgres.address, port = aws_db_instance.postgres.port }
    redis        = { host = aws_elasticache_replication_group.redis.primary_endpoint_address, port = 6379 }
    media_bucket = aws_s3_bucket.media.id
    # From this and prices.json the control host works out what the run costs.
    budget       = { began = var.began, spent = var.spent, bill = local.bill, approval = var.approval }
    caps         = var.caps
    keep_history = var.keep_history
    chat_lanes   = var.chat_lanes
    chat_threads = var.chat_threads
    placement    = local.placement
    # How the control host may start a program again: see repair.tf.
    repair = {
      documents = { for name, d in aws_ssm_document.repair : name => { name = d.name, version = d.default_version } }
      services  = local.repairable
    }
  }
}

# What cannot work, found before anything is made.
resource "terraform_data" "sizes" {
  lifecycle {
    precondition {
      condition     = local.all_vcpus <= local.most_vcpus
      error_message = "The machines would have ${local.all_vcpus} vCPUs. The most for a run is ${local.most_vcpus}, and nothing raises it."
    }
    precondition {
      condition     = local.all_vcpus == local.size.vcpus
      error_message = "${var.profile} is a fleet with ${local.size.vcpus} vCPUs, and this would be ${local.all_vcpus} on ${length(local.nodes)} machines."
    }
    precondition {
      condition     = var.zone != var.standby_zone && alltrue([for n in local.nodes : local.zones[n.subnet] == var.zone])
      error_message = "A machine of ${var.profile} would not be in ${var.zone}. standby_zone must be another one: RDS asks for a subnet there, and nothing runs in it."
    }
    precondition {
      condition     = length(distinct([for n in local.nodes : n.ip])) == length(local.nodes)
      error_message = "Two machines would have the same address."
    }
    precondition {
      # The plan brings 201,000 people online, and 2% are never used, as in
      # test/load/control/room.go.
      condition = (
        var.caps.server_users * local.size.app * 0.98 >= 201000 && var.caps.worker_users * local.size.worker * 0.98 >= 201000 &&
        var.caps.worker_sends * local.size.worker * 0.98 >= 10100
      )
      error_message = "The load does not fit into the caps. In ${var.profile} a Connection server must take ${ceil(201000 / 0.98 / local.size.app)} users, and a worker ${ceil(201000 / 0.98 / local.size.worker)} users and ${ceil(10100 / 0.98 / local.size.worker)} messages a second."
    }
    precondition {
      condition     = timecmp(var.expires_at, timeadd(plantimestamp(), "${var.approval.approved_max_runtime_seconds}s")) <= 0 && timecmp(var.expires_at, plantimestamp()) > 0
      error_message = "The expiry must be in the future and at most ${var.approval.approved_max_runtime_seconds / 3600} hours away, as it is approved."
    }
  }
}
