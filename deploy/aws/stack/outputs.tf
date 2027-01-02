output "fleet" {
  description = "All machines and addresses. No secrets."
  value       = local.fleet
}

output "bill" {
  description = "How many of each line of ../prices.json are running. cost.sh turns it into money."
  value       = local.bill
}

output "vcpus" {
  description = "Of all machines together, for the limit of the account and for that of the owner."
  value       = local.all_vcpus
}

output "control_address" {
  value = aws_instance.node["control"].public_ip
}

output "postgres_id" {
  value = aws_db_instance.postgres.identifier
}

output "redis_id" {
  value = aws_elasticache_replication_group.redis.id
}

output "inventory" {
  description = "Where each machine must be, known before anything is made. ../placement.py checks it, and then compares it with what AWS says."
  value = [for name, n in local.nodes : {
    name    = name
    cluster = n.cluster
    type    = n.type
    ip      = n.ip
    public  = n.role == "control"
    zone    = local.zones[n.subnet]
    zone_id = var.zone_id
  }]
}

locals {
  vcpus       = { large = 2, xlarge = 4, "2xlarge" = 8 }
  all_vcpus   = sum([for n in local.nodes : local.vcpus[split(".", n.type)[1]]])
  postgres_gb = 50

  all_disks = flatten([for n in local.nodes : n.disks])
  bill = merge(
    { for line in distinct([for n in local.nodes : n.line]) : line => length([for n in local.nodes : n if n.line == line]) },
    {
      "control/public-ipv4"       = 1
      "disk/gp3-gb"               = local.system_gb * length(local.nodes) + sum([for d in local.all_disks : d.gb if !try(d.logs, false)])
      "disk/gp3-iops-above-3000"  = sum([for d in local.all_disks : d.iops - 3000])
      "disk/gp3-mbps-above-125"   = sum([for d in local.all_disks : d.mbps - 125])
      "logs/gp3-gb"               = local.logs_gb * length(local.nodes) + sum([for d in local.all_disks : d.gb if try(d.logs, false)])
      "redis/${local.redis_type}" = 1
      "repair/endpoint"           = length(aws_vpc_endpoint.orders)
      "postgres/db.r7g.large"     = 1
      "postgres/gp3-gb"           = local.postgres_gb
    },
  )
}
