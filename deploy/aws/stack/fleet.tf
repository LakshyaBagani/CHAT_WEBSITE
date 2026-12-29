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

  # pilot: 10,000 users. core: 100,000. climb: 150,000. break250: 350,000, or
  # until the backend fails. It needs 196 vCPUs.
  presets = {
    pilot = {
      app_servers  = 6, chat_shards = 6, cassandra_nodes = 3, media_servers = 2
      chat_workers = 2, media_workers = 1, media_worker_type = "c7g.xlarge"
    }
    core = {
      app_servers  = 6, chat_shards = 6, cassandra_nodes = 3, media_servers = 2
      chat_workers = 6, media_workers = 3, media_worker_type = "c7g.2xlarge"
    }
    climb = {
      app_servers  = 6, chat_shards = 6, cassandra_nodes = 3, media_servers = 2
      chat_workers = 9, media_workers = 3, media_worker_type = "c7g.2xlarge"
    }
    break250 = {
      app_servers  = 12, chat_shards = 12, cassandra_nodes = 6, media_servers = 2
      chat_workers = 18, media_workers = 4, media_worker_type = "c7g.2xlarge"
    }
    # break250x: the plan of break250 with the same 196 vCPUs, split by what each
    # part costs for a message. Cassandra is full first, and the workers have
    # room, so 12 nodes more take the place of 10 workers and one that calls.
    break250x = {
      app_servers  = 12, chat_shards = 12, cassandra_nodes = 18, media_servers = 2
      chat_workers = 8, media_workers = 3, media_worker_type = "c8g.2xlarge"
    }
    # axes250: looks for one limit after the other. It takes all 200 vCPUs of the
    # account, and none of its sizes can be changed: see planned_fleet.
    axes250 = {
      app_servers  = 12, chat_shards = 12, cassandra_nodes = 12, media_servers = 2
      chat_workers = 15, media_workers = 3, media_worker_type = "c7g.2xlarge"
    }
  }
  preset = local.presets[var.profile]

  # Six hours, or what the owner has approved for axes250.
  longest = var.profile == "axes250" && var.approval != null ? var.approval.approved_max_runtime_seconds : 21600

  # What the load tool plays. It has no plan with the name break250x.
  plan = var.profile == "break250x" ? "break250" : var.profile

  # With a fixed number of vCPUs only a faster one helps: the 8g machines
  # (Graviton4) do about a quarter more than the 7g ones, for a tenth more money.
  generation = coalesce(var.generation, var.profile == "break250x" ? "8g" : "7g")
  size = {
    app_servers       = coalesce(var.app_servers, local.preset.app_servers)
    chat_shards       = coalesce(var.chat_shards, local.preset.chat_shards)
    cassandra_nodes   = coalesce(var.cassandra_nodes, local.preset.cassandra_nodes)
    media_servers     = coalesce(var.media_servers, local.preset.media_servers)
    chat_workers      = coalesce(var.chat_workers, local.preset.chat_workers)
    media_workers     = coalesce(var.media_workers, local.preset.media_workers)
    media_worker_type = coalesce(var.media_worker_type, replace(local.preset.media_worker_type, "/[78]g/", local.generation))
  }

  # The results of axes250 are about this fleet and no other.
  planned_fleet = jsonencode(local.size) == jsonencode(local.preset) && local.generation == "7g"

  # Each of the 8 workers of break250x may hold 43,750 users, and nobody has
  # measured their memory: so 16 GB and not 8.
  chat_worker_family = var.profile == "break250x" ? "m" : "c"

  # Its Valkey serves more users than that of break250 will ever see. From an
  # xlarge on, ElastiCache does TLS outside the one thread that runs commands.
  redis_type = var.profile == "break250x" ? "cache.r7g.xlarge" : "cache.r7g.large"

  # Every machine has a system disk of 20 GB and 10 GB more for its logs.
  system_gb = 20
  logs_gb   = 10

  # 3000 IOPS and 125 MB/s are included in the price of every gp3 disk. More
  # would not help Cassandra: an r7g.xlarge or r8g.xlarge sustains 6000 IOPS and
  # 156 MB/s for all its disks together. So the commit log has a small disk of its
  # own, whose included IOPS cost less than bought ones, and whose fsync at every
  # write does not wait for compactions. Disks of one machine must differ in size:
  # that is how boot.sh tells them apart. The disk of the control host is faster,
  # because everybody waits for it in the last hour: the evidence is written, sorted
  # by the audit and copied. If all of axes250 passes, there are 1.5 billion
  # records: about 20 GB, and up to 140 GB more while the audit sorts them.
  included = { iops = 3000, mbps = 125 }
  disks = {
    cassandra = [
      # 18 nodes share the data of break250x. If all of axes250 passes, each of its 12
      # nodes has about 220 GB, uneven by a tenth, and needs room to compact. The load
      # tool adds nothing once a disk will be 80% full, so 320 is the smallest size
      # with which the disk does not end the run.
      merge(local.included, { mount = "/var/lib/cassandra", gb = lookup({ break250x = 100, axes250 = 320 }, var.profile, 200) }),
      merge(local.included, { mount = "/var/lib/cassandra-commitlog", gb = 25 }),
    ]
    kafka   = [merge(local.included, { mount = "/var/lib/kafka", gb = 150 })]
    control = [merge(local.included, { mount = "/var/lib/load", gb = var.profile == "axes250" ? 200 : 100, mbps = 500, logs = true })]
  }

  # Each group is one line of the bill. "first" is the number of its first
  # machine, "ip" the last part of that machine's address.
  groups = {
    app          = { role = "app", cluster = "app", name = "app", first = 1, count = local.size.app_servers, type = "c${local.generation}.xlarge", subnet = "servers", ip = 11 }
    cassandra    = { role = "cassandra", cluster = "cassandra", name = "cassandra", first = 1, count = local.size.cassandra_nodes, type = "r${local.generation}.xlarge", subnet = "servers", ip = 61 }
    kafka        = { role = "kafka", cluster = "kafka", name = "kafka", first = 1, count = 3, type = "m${local.generation}.xlarge", subnet = "servers", ip = 81 }
    media        = { role = "media", cluster = "media", name = "media", first = 1, count = local.size.media_servers, type = "c${local.generation}.large", subnet = "test", ip = 11 }
    chat-worker  = { role = "worker", cluster = "workers", name = "worker", first = 0, count = local.size.chat_workers, type = "${local.chat_worker_family}${local.generation}.xlarge", subnet = "test", ip = 50 }
    media-worker = { role = "worker", cluster = "workers", name = "worker", first = local.size.chat_workers, count = local.size.media_workers, type = local.size.media_worker_type, subnet = "test", ip = 50 + local.size.chat_workers }
    control      = { role = "control", cluster = "control", name = "control", first = 1, count = 1, type = "m${local.generation}.xlarge", subnet = "public", ip = 10 }
  }

  nodes = merge([
    for group, g in local.groups : {
      for i in range(g.count) : (group == "control" ? "control" : "${g.name}-${g.first + i}") => {
        role    = g.role
        cluster = g.cluster
        number  = g.first + i
        plays   = g.role == "worker" ? trimsuffix(group, "-worker") : null
        line    = "${group}/${g.type}"
        type    = g.type
        subnet  = g.subnet
        ip      = cidrhost(local.subnets[g.subnet], g.ip + i)
        disks   = lookup(local.disks, g.role, [])
      }
    }
  ]...)

  # What the machines may know about the fleet. There are no secrets in it.
  fleet = {
    run_id       = var.run_id
    profile      = local.plan
    expires_at   = var.expires_at
    region       = var.region
    storage_mode = var.storage_mode
    cassandra = {
      concurrent_writes = var.cassandra_concurrent_writes
      request_threads   = var.cassandra_request_threads
      heap_gb           = var.cassandra_heap_gb
    }
    bucket     = var.artifact_bucket
    test_range = local.subnets.test
    shards     = [for i in range(local.size.chat_shards) : "s${i}"]
    hosts = [
      for name, n in local.nodes : {
        name    = name
        role    = n.role
        cluster = n.cluster
        number  = n.number
        plays   = n.plays
        ip      = n.ip
        disks   = [for d in n.disks : { mount = d.mount, gb = d.gb }]
      }
    ]
    postgres     = { host = aws_db_instance.postgres.address, port = aws_db_instance.postgres.port }
    redis        = { host = aws_elasticache_replication_group.redis.primary_endpoint_address, port = 6379 }
    media_bucket = aws_s3_bucket.media.id
    # From this and prices.json the control host works out what the run costs.
    budget = var.began == null ? null : { began = var.began, spent = var.spent, bill = local.bill, approval = var.approval }
    # How the control host may start a program again: see repair.tf.
    repair = local.repairs ? {
      documents = { for name, d in aws_ssm_document.repair : name => { name = d.name, version = d.default_version } }
      services  = local.repairable
    } : null
  }
}

# Sizes that cannot work, found before anything is made.
resource "terraform_data" "sizes" {
  lifecycle {
    precondition {
      condition     = local.size.app_servers >= 3 && local.size.app_servers <= 40 && local.size.app_servers != 5
      error_message = "3 to 40 app servers, but not 5: they must fit into groups of 3 or 4, see candidates in hosts/render.py."
    }
    precondition {
      condition     = local.size.chat_shards <= local.size.app_servers && 2 * local.size.chat_shards >= local.size.app_servers
      error_message = "At most one shard for each app server, and at least one for every 2, or a Chat server has nothing to do."
    }
    precondition {
      condition     = local.size.cassandra_nodes >= 3 && local.size.cassandra_nodes <= 20
      error_message = "3 to 20 Cassandra nodes: every row has 3 copies, and the addresses after them belong to Kafka."
    }
    precondition {
      condition     = local.size.media_servers >= 1 && local.size.media_servers <= 30
      error_message = "1 to 30 media servers."
    }
    precondition {
      condition     = local.size.chat_workers + local.size.media_workers >= 1 && local.size.chat_workers + local.size.media_workers <= 200
      error_message = "1 to 200 workers."
    }
    precondition {
      condition     = var.profile != "axes250" || (local.planned_fleet && local.all_vcpus == 200)
      error_message = "The fleet of axes250 is fixed: 12 app servers, 12 shards, 12 Cassandra, 2 media, 15 + 3 workers, all 7g, 200 vCPUs. This would be ${jsonencode(local.size)}, ${local.generation}, ${local.all_vcpus} vCPUs."
    }
    precondition {
      condition     = var.profile != "axes250" || var.began != null
      error_message = "axes250 needs to know when the run began, or it could not count its money. up.sh says it."
    }
    precondition {
      condition     = var.profile != "axes250" || var.approval != null
      error_message = "axes250 needs the approval of its owner. up.sh says it."
    }
    precondition {
      condition     = local.all_vcpus <= 200
      error_message = "The machines would have ${local.all_vcpus} vCPUs. The most for a run is 200."
    }
    precondition {
      condition     = timecmp(var.expires_at, timeadd(plantimestamp(), "${local.longest}s")) <= 0 && timecmp(var.expires_at, plantimestamp()) > 0
      error_message = "The expiry must be in the future and at most ${local.longest / 3600} hours away."
    }
  }
}
