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

  # pilot: 10,000 users. core: 100,000. climb: 150,000. break250: 250,000 and
  # then up until something fails; it does not fit into the budget of the others.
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
      app_servers  = 10, chat_shards = 10, cassandra_nodes = 6, media_servers = 2
      chat_workers = 16, media_workers = 4, media_worker_type = "c7g.2xlarge"
    }
  }
  preset = local.presets[var.profile]
  size = {
    app_servers       = coalesce(var.app_servers, local.preset.app_servers)
    chat_shards       = coalesce(var.chat_shards, local.preset.chat_shards)
    cassandra_nodes   = coalesce(var.cassandra_nodes, local.preset.cassandra_nodes)
    media_servers     = coalesce(var.media_servers, local.preset.media_servers)
    chat_workers      = coalesce(var.chat_workers, local.preset.chat_workers)
    media_workers     = coalesce(var.media_workers, local.preset.media_workers)
    media_worker_type = coalesce(var.media_worker_type, local.preset.media_worker_type)
  }

  # Every machine has a system disk of 20 GB and 10 GB more for its logs.
  system_gb = 20
  logs_gb   = 10

  # 3000 IOPS and 125 MB/s are included in the price of every gp3 disk. More
  # would not help Cassandra: an r7g.xlarge sustains 6000 IOPS and 156 MB/s for
  # all its disks together. So the commit log has a small disk of its own, whose
  # included IOPS cost less than bought ones, and whose fsync at every write does
  # not wait for compactions. Disks of one machine must differ in size: that is
  # how boot.sh tells them apart.
  included = { iops = 3000, mbps = 125 }
  disks = {
    cassandra = [
      merge(local.included, { mount = "/var/lib/cassandra", gb = 200 }),
      merge(local.included, { mount = "/var/lib/cassandra-commitlog", gb = 25 }),
    ]
    kafka   = [merge(local.included, { mount = "/var/lib/kafka", gb = 150 })]
    control = [merge(local.included, { mount = "/var/lib/load", gb = 100, logs = true })]
  }

  # Each group is one line of the bill. "first" is the number of its first
  # machine, "ip" the last part of that machine's address.
  groups = {
    app          = { role = "app", cluster = "app", name = "app", first = 1, count = local.size.app_servers, type = "c7g.xlarge", subnet = "servers", ip = 11 }
    cassandra    = { role = "cassandra", cluster = "cassandra", name = "cassandra", first = 1, count = local.size.cassandra_nodes, type = "r7g.xlarge", subnet = "servers", ip = 61 }
    kafka        = { role = "kafka", cluster = "kafka", name = "kafka", first = 1, count = 3, type = "m7g.xlarge", subnet = "servers", ip = 81 }
    media        = { role = "media", cluster = "media", name = "media", first = 1, count = local.size.media_servers, type = "c7g.large", subnet = "test", ip = 11 }
    chat-worker  = { role = "worker", cluster = "workers", name = "worker", first = 0, count = local.size.chat_workers, type = "c7g.xlarge", subnet = "test", ip = 50 }
    media-worker = { role = "worker", cluster = "workers", name = "worker", first = local.size.chat_workers, count = local.size.media_workers, type = local.size.media_worker_type, subnet = "test", ip = 50 + local.size.chat_workers }
    control      = { role = "control", cluster = "control", name = "control", first = 1, count = 1, type = "m7g.xlarge", subnet = "public", ip = 10 }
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
    run_id     = var.run_id
    profile    = var.profile
    expires_at = var.expires_at
    region     = var.region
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
      condition     = local.size.cassandra_nodes >= 3 && local.size.cassandra_nodes <= 15
      error_message = "3 to 15 Cassandra nodes: every row has 3 copies."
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
      condition     = timecmp(var.expires_at, timeadd(plantimestamp(), "6h")) <= 0 && timecmp(var.expires_at, plantimestamp()) > 0
      error_message = "The expiry must be in the future and at most 6 hours away."
    }
  }
}
