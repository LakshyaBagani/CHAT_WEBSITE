# terraform test: no account is used, AWS is a stand-in.
mock_provider "aws" {
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/mock" }
  }
  mock_resource "aws_s3_bucket" {
    defaults = { arn = "arn:aws:s3:::mock", id = "chat-load-test-media-mock" }
  }
  mock_resource "aws_db_instance" {
    defaults = { address = "postgres.mock.ap-south-1.rds.amazonaws.com", port = 5432 }
  }
  mock_resource "aws_elasticache_replication_group" {
    defaults = { primary_endpoint_address = "master.redis.mock.aps1.cache.amazonaws.com" }
  }
  mock_resource "aws_ssm_document" {
    defaults = { arn = "arn:aws:ssm:ap-south-1:123456789012:document/mock", default_version = "1" }
  }
  mock_resource "aws_instance" {
    defaults = { arn = "arn:aws:ec2:ap-south-1:123456789012:instance/i-mock" }
  }
  mock_resource "aws_iam_access_key" {
    defaults = { id = "MOCKACCESSKEY", secret = "mock-secret-key" }
  }
  mock_data "aws_availability_zone" {
    defaults = { zone_id = "aps1-az7" } # made up: no such zone
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  mock_data "aws_ssm_parameter" {
    defaults = { value = "ami-0123456789abcdef0" }
  }
}

variables {
  account_id      = "123456789012"
  run_id          = "r12261530"
  expires_at      = timeadd(timestamp(), "4h")
  artifact_bucket = "chat-load-test-artifacts-mock"
  operator_cidr   = "203.0.113.7/32"
  ssh_public_key  = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIMockMockMockMockMockMockMockMockMockMockMock"
  profile         = "bk300"
  began           = "2026-12-26T15:30:00Z"
  zone_id         = "aps1-az7"
  # Made up: nobody has measured them.
  caps     = { server_users = 9000, worker_users = 20600, worker_sends = 1100, worker_calls = 210 }
  approval = { soft_budget_usd = 100, approved_max_cost_usd = 150, nominal_runtime_seconds = 18000, approved_max_runtime_seconds = 21600, guaranteed_cleanup_reserve_seconds = 3600, cleanup_cost_reserve_usd = 10 }
}

# ---- The two fleets: each makes what prices.json counts. check.sh uses these
# runs by their names. That more than 300 vCPUs are refused is checked there too,
# with a changed copy of fleet.tf, because no variable can ask for more. ----

run "bk300" {
  command = apply
  variables {
    profile = "bk300"
    began   = "2026-12-26T15:30:00Z"
    spent   = 1.5
  }
  assert {
    condition = { for id, n in output.bill : id => n if n > 0 } == {
      for l in jsondecode(file("../prices.json")).lines : l.id => l.quantity.bk300 if l.counted == "fleet" && l.quantity.bk300 > 0
    }
    error_message = "Not the quantities of prices.json: ${jsonencode(output.bill)}"
  }
  assert {
    condition = { for kind in distinct([for i in aws_instance.node : "${i.tags.role} ${i.instance_type}"]) :
      kind => length([for i in aws_instance.node : i if "${i.tags.role} ${i.instance_type}" == kind]) } == {
      "app c7g.xlarge"     = 44
      "bookie r7g.xlarge"  = 6
      "kafka m7g.2xlarge"  = 5
      "media c7g.xlarge"   = 4
      "worker c7g.xlarge"  = 10
      "control m7g.xlarge" = 1
    }
    error_message = "Not the planned machines: ${jsonencode(output.bill)}"
  }
  assert {
    condition     = output.vcpus == 300 && output.fleet.vcpus == 300 && output.vcpus <= local.most_vcpus && local.most_vcpus == 300
    error_message = "The README says 300 vCPUs, and the most is 300: ${output.vcpus}."
  }
  assert {
    condition     = length(output.fleet.hosts) == 70 && length(output.inventory) == 70 && length(distinct([for h in output.fleet.hosts : h.ip])) == 70
    error_message = "The README says 70 machines, each with an address of its own."
  }
  assert {
    condition     = output.fleet.shards == [for i in range(44) : "s${i}"]
    error_message = "One shard for each app server."
  }
  assert {
    condition     = [for p in aws_db_parameter_group.postgres.parameter : p.value if p.name == "max_connections"] == ["3680"]
    error_message = "44 app servers open up to 3520 connections to PostgreSQL."
  }
  assert {
    condition     = output.fleet.profile == "bk300" && output.fleet.budget.began == "2026-12-26T15:30:00Z" && output.fleet.budget.spent == 1.5 && output.fleet.budget.bill == output.bill && output.fleet.budget.approval == var.approval
    error_message = "The control host could not count the money."
  }
  assert {
    condition     = output.fleet.caps == var.caps && !output.fleet.keep_history && output.fleet.chat_lanes && output.fleet.chat_threads == null
    error_message = "The lanes are on and the other switches off unless the run says something else."
  }
}

run "bk200" {
  command = apply
  variables {
    profile = "bk200"
    began   = "2026-12-26T15:30:00Z"
    spent   = 1.5
  }
  assert {
    condition = { for id, n in output.bill : id => n if n > 0 } == {
      for l in jsondecode(file("../prices.json")).lines : l.id => l.quantity.bk200 if l.counted == "fleet" && l.quantity.bk200 > 0
    }
    error_message = "Not the quantities of prices.json: ${jsonencode(output.bill)}"
  }
  assert {
    condition = { for kind in distinct([for i in aws_instance.node : "${i.tags.role} ${i.instance_type}"]) :
      kind => length([for i in aws_instance.node : i if "${i.tags.role} ${i.instance_type}" == kind]) } == {
      "app c7g.xlarge"     = 23
      "bookie r7g.xlarge"  = 6
      "kafka m7g.2xlarge"  = 3
      "media c7g.xlarge"   = 4
      "worker c7g.xlarge"  = 10
      "control m7g.xlarge" = 1
    }
    error_message = "Not the planned machines: ${jsonencode(output.bill)}"
  }
  assert {
    condition     = output.vcpus == 200 && output.fleet.vcpus == 200 && output.vcpus <= local.most_vcpus && local.most_vcpus == 300
    error_message = "The README says 200 vCPUs, and the most is 300: ${output.vcpus}."
  }
  assert {
    condition     = length(output.fleet.hosts) == 47 && length(output.inventory) == 47 && length(distinct([for h in output.fleet.hosts : h.ip])) == 47
    error_message = "The README says 47 machines, each with an address of its own."
  }
  assert {
    condition     = output.fleet.shards == [for i in range(23) : "s${i}"]
    error_message = "One shard for each app server."
  }
  assert {
    condition     = [for p in aws_db_parameter_group.postgres.parameter : p.value if p.name == "max_connections"] == ["2000"]
    error_message = "23 app servers open up to 1840 connections to PostgreSQL."
  }
  assert {
    condition     = output.fleet.profile == "bk200" && output.fleet.budget.began == "2026-12-26T15:30:00Z" && output.fleet.budget.spent == 1.5 && output.fleet.budget.bill == output.bill && output.fleet.budget.approval == var.approval
    error_message = "The control host could not count the money."
  }
  assert {
    condition     = output.fleet.caps == var.caps && !output.fleet.keep_history && output.fleet.chat_lanes && output.fleet.chat_threads == null
    error_message = "The lanes are on and the other switches off unless the run says something else."
  }
}

run "the_switches_reach_the_machines" {
  command = apply
  variables {
    chat_threads = 2
    chat_lanes   = false
    keep_history = true
  }
  assert {
    condition     = output.fleet.chat_threads == 2 && !output.fleet.chat_lanes && output.fleet.keep_history
    error_message = "A switch got lost: ${jsonencode([output.fleet.chat_threads, output.fleet.chat_lanes, output.fleet.keep_history])}"
  }
}

# ---- One zone ----

run "everything_is_in_one_zone" {
  command = apply
  assert {
    condition     = alltrue([for i in aws_instance.node : contains([for s in aws_subnet.all : s.id if s.availability_zone == "ap-south-1a"], i.subnet_id)]) && alltrue([for h in output.fleet.hosts : h.zone == "ap-south-1a" && h.zone_id == "aps1-az7"])
    error_message = "A machine is in another zone."
  }
  assert {
    # What is in the second zone: one subnet, which nothing uses but the group of RDS.
    condition     = [for name, s in aws_subnet.all : name if s.availability_zone != "ap-south-1a"] == ["standby"]
    error_message = "Something else is in another zone."
  }
  assert {
    condition     = !aws_db_instance.postgres.multi_az && aws_db_instance.postgres.availability_zone == "ap-south-1a"
    error_message = "PostgreSQL must be one server in the zone."
  }
  assert {
    condition = (aws_elasticache_replication_group.redis.num_cache_clusters == 1 && !aws_elasticache_replication_group.redis.multi_az_enabled &&
      !aws_elasticache_replication_group.redis.automatic_failover_enabled && aws_elasticache_replication_group.redis.preferred_cache_cluster_azs == tolist(["ap-south-1a"]) &&
    length(aws_elasticache_subnet_group.redis.subnet_ids) == 1)
    error_message = "Valkey must be one server in the zone."
  }
  assert {
    condition     = alltrue([for e in aws_vpc_endpoint.orders : e.subnet_ids == toset([aws_subnet.all["servers"].id])])
    error_message = "The way to Systems Manager must be in the zone."
  }
  assert {
    condition     = output.fleet.placement == { mode = "single_az", zone = "ap-south-1a", zone_id = "aps1-az7" }
    error_message = "The machines must know where they have to be."
  }
}

run "refuses_a_zone_with_another_id" {
  command = plan
  variables {
    zone_id = "aps1-az8"
  }
  expect_failures = [data.aws_availability_zone.only]
}

run "refuses_a_name_as_id" {
  command = plan
  variables {
    zone_id = "ap-south-1a"
  }
  expect_failures = [var.zone_id]
}

run "needs_the_other_zone_to_be_empty" {
  command = plan
  variables {
    standby_zone = "ap-south-1a"
  }
  expect_failures = [terraform_data.sizes]
}

# ---- Repairs: two orders, for the programs of the backend, and no other right ----

run "it_can_repair" {
  command = apply
  assert {
    condition = output.fleet.repair == {
      documents = {
        diagnose = { name = "chat-load-r12261530-diagnose", version = "1" }
        restart  = { name = "chat-load-r12261530-restart", version = "1" }
      }
      services = local.repairable
    }
    error_message = "Not what the control host needs: ${jsonencode(output.fleet.repair)}"
  }
  assert {
    condition = alltrue([
      for name, d in aws_ssm_document.repair : (
        d.document_type == "Command" &&
        length(jsondecode(d.content).mainSteps) == 1 &&
        jsondecode(d.content).mainSteps[0].inputs.runCommand == ["/usr/local/bin/repair.sh ${name} '{{ service }}' '{{ token }}'"] &&
        keys(jsondecode(d.content).parameters) == ["service", "token"] &&
        jsondecode(d.content).parameters.token.allowedPattern == "^[a-z0-9-]{8,64}$" &&
        toset(jsondecode(d.content).parameters.service.allowedValues) == toset(flatten(values(local.repairable)))
      )
    ]) && length(aws_ssm_document.repair) == 2
    error_message = "A document can do more than call repair.sh with two checked words."
  }
  assert {
    condition     = alltrue([for s in flatten(values(local.repairable)) : can(regex("^[a-z]+$", s))]) && length(setintersection(flatten(values(local.repairable)), ["postgres", "redis", "valkey", "worker", "prometheus"])) == 0
    error_message = "A name that must never be started again."
  }
  assert {
    condition     = contains(output.fleet.repair.services.app, "bridge") && contains(output.fleet.repair.services.app, "chat") && contains(output.fleet.repair.services.bookie, "bookie")
    error_message = "The load tool must be able to start Chat, the bridges and the bookies again."
  }
  assert {
    condition = { for s in jsondecode(aws_iam_role_policy.order.policy).Statement : s.Sid => flatten([s.Action]) } == {
      OnlyTheseOrders   = ["ssm:SendCommand"]
      OnlyTheseMachines = ["ssm:SendCommand"]
      Look              = ["ssm:DescribeInstanceInformation", "ssm:GetCommandInvocation", "ssm:ListCommands"]
    }
    error_message = "The control host has another right."
  }
  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.order.policy).Statement :
      !strcontains(jsonencode(s.Resource), "*") && (s.Sid == "OnlyTheseOrders" ? length(s.Resource) == 2 :
        length(s.Resource) == 59 && s.Condition.StringEquals["ssm:resourceTag/run_id"] == var.run_id && s.Condition.StringEquals["ssm:resourceTag/role"] == ["app", "bookie", "kafka", "media"]
      ) if contains(flatten([s.Action]), "ssm:SendCommand")
    ])
    error_message = "An order could go to a machine outside of the backend of this run, or be another one."
  }
  assert {
    condition = keys(aws_iam_role_policy.answer) == ["app", "bookie", "kafka", "media"] && alltrue(flatten([
      for p in aws_iam_role_policy.answer : [
        for s in jsondecode(p.policy).Statement : [
          for a in s.Action : a == "ssm:UpdateInstanceInformation" || can(regex("^(ssmmessages:(Create|Open)ControlChannel|ec2messages:[A-Za-z]+)$", a))
        ]
      ]
    ]))
    error_message = "A machine may do more than answer, or a worker may be asked."
  }
  assert {
    condition = (
      keys(aws_vpc_endpoint.orders) == ["ec2messages", "ssm", "ssmmessages"] &&
      alltrue([for e in aws_vpc_endpoint.orders : e.vpc_endpoint_type == "Interface" && e.private_dns_enabled && length(e.subnet_ids) == 1]) &&
      keys(aws_vpc_security_group_ingress_rule.orders) == ["app", "bookie", "control", "kafka", "media"] &&
      alltrue([for r in aws_vpc_security_group_ingress_rule.orders : r.from_port == 443 && r.to_port == 443 && r.cidr_ipv4 == null])
    )
    error_message = "Not the way to Systems Manager, or one for more machines."
  }
}

# ---- Money: everything goes away by itself ----

run "every_machine_can_be_deleted" {
  command = apply
  assert {
    condition     = alltrue([for i in aws_instance.node : i.instance_initiated_shutdown_behavior == "terminate" && !i.disable_api_termination])
    error_message = "A machine that switches itself off must be deleted."
  }
  assert {
    condition = alltrue(flatten([
      for i in aws_instance.node : [i.root_block_device[0].delete_on_termination, [for d in i.ebs_block_device : d.delete_on_termination]]
    ]))
    error_message = "A disk would stay after its machine."
  }
  assert {
    condition = alltrue(flatten([
      for i in aws_instance.node : [
        i.volume_tags.project == "chat-load-test" && i.volume_tags.run_id == var.run_id && i.volume_tags.expires_at == var.expires_at
      ]
    ]))
    error_message = "A disk without the tags: the guard would not find it."
  }
  assert {
    condition = alltrue([
      for i in aws_instance.node : strcontains(i.user_data, "OnCalendar=${formatdate("YYYY-MM-DD hh:mm:ss 'UTC'", var.expires_at)}\n")
    ])
    error_message = "A machine without its own end."
  }
  assert {
    condition = (
      aws_db_instance.postgres.skip_final_snapshot && !aws_db_instance.postgres.deletion_protection &&
      aws_db_instance.postgres.backup_retention_period == 0 && aws_db_instance.postgres.delete_automated_backups &&
      aws_elasticache_replication_group.redis.snapshot_retention_limit == 0 && aws_s3_bucket.media.force_destroy
    )
    error_message = "Something would stay after the run, or could not be deleted."
  }
  assert {
    condition     = local.tags == { project = "chat-load-test", run_id = var.run_id, expires_at = var.expires_at }
    error_message = "The guard looks for these tags."
  }
}

run "boot_can_tell_the_disks_apart" {
  command = apply
  assert {
    condition = alltrue([
      for i in aws_instance.node : length(distinct(concat([i.root_block_device[0].volume_size], [for d in i.ebs_block_device : d.volume_size]))) == 1 + length(i.ebs_block_device)
    ])
    error_message = "boot.sh knows each disk by its size."
  }
  assert {
    condition = alltrue([
      for i in aws_instance.node : toset([for d in i.ebs_block_device : d.volume_size]) == toset([200, 25]) if i.tags.role == "bookie"
    ])
    error_message = "Each bookie has a disk for ledgers and one for the journal."
  }
}

run "may_take_the_approved_time" {
  command = plan
  variables {
    expires_at = timeadd(timestamp(), "359m")
  }
  assert {
    condition     = output.vcpus == 300
    error_message = "Not the fleet of bk300."
  }
}

run "refuses_more_than_the_approved_time" {
  command = plan
  variables {
    expires_at = timeadd(timestamp(), "362m")
  }
  expect_failures = [terraform_data.sizes]
}

run "refuses_an_expiry_in_the_past" {
  command = plan
  variables {
    expires_at = timeadd(timestamp(), "-1m")
  }
  expect_failures = [terraform_data.sizes]
}

# ---- Who can reach what ----

run "only_the_control_host_is_public" {
  command = apply
  assert {
    condition     = [for name, i in aws_instance.node : name if i.associate_public_ip_address] == ["control"]
    error_message = "Only the control host may have a public address."
  }
  assert {
    condition     = aws_vpc_security_group_ingress_rule.ssh.cidr_ipv4 == var.operator_cidr && aws_vpc_security_group_ingress_rule.ssh.from_port == 22 && aws_vpc_security_group_ingress_rule.ssh.to_port == 22
    error_message = "From outside only SSH, and only from the operator."
  }
  assert {
    condition     = alltrue([for r in aws_vpc_security_group_ingress_rule.all : r.cidr_ipv4 == null && r.referenced_security_group_id != null])
    error_message = "Inside, rules name a group and never a range of addresses."
  }
  assert {
    # The agent, metrics, login codes, orders for workers, Envoy's admin page.
    condition = alltrue([
      for r in local.rules : r.from == "control"
      if anytrue([for port in [7070, 7071, 7072, 7073, 6789, 9641, 9901, 9106] : r.ports[0] <= port && port <= r.ports[1] && r.protocol == "tcp"])
    ])
    error_message = "An admin port can be reached by more than the control host."
  }
  assert {
    condition     = length(aws_vpc_security_group_ingress_rule.all) == length(local.rules)
    error_message = "Two rules have the same name."

  }
  assert {
    # The bridge listens on all addresses. Nobody else may reach it.
    condition     = alltrue([for r in local.rules : r.to != "app" || r.ports[0] > 9500 || r.ports[1] < 9500])
    error_message = "Port 9500 is open."
  }
}

run "refuses_the_whole_internet" {
  command = plan
  variables {
    operator_cidr = "0.0.0.0/0"
  }
  expect_failures = [var.operator_cidr]
}

# ---- Secrets ----

run "no_secret_can_be_seen" {
  command = apply
  assert {
    condition = alltrue(flatten([
      for secret in concat(values(local.passwords), [aws_iam_access_key.media.secret]) : [
        !strcontains(nonsensitive(jsonencode(local.fleet)), nonsensitive(secret)),
        [for i in aws_instance.node : !strcontains(i.user_data, nonsensitive(secret))],
      ]
    ]))
    error_message = "A secret is in fleet.json or in the user data."
  }
  assert {
    condition = alltrue(flatten([
      for role in local.machines : [
        for s in jsondecode(aws_iam_role_policy.machine[role].policy).Statement : [
          for r in flatten([s.Resource]) : endswith(r, "/secrets/${role}/*") if strcontains(r, "secrets")
        ]
      ]
    ]))
    error_message = "A machine may read the secrets of another role."
  }
  assert {
    condition = alltrue(flatten([
      for role in local.machines : [
        for s in jsondecode(aws_iam_role_policy.machine[role].policy).Statement : role == "control" if s.Sid == "Write"
      ]
    ]))
    error_message = "Only the control host may write to the bucket."
  }
}

# ---- The limit of the roles ----

run "roles_have_no_limit_by_default" {
  command = apply
  assert {
    condition     = alltrue([for r in aws_iam_role.machine : r.permissions_boundary == null || r.permissions_boundary == ""])
    error_message = "A policy that nobody has named would not exist."
  }
}

run "roles_get_the_limit" {
  command = apply
  variables {
    permissions_boundary = "some-limit"
  }
  assert {
    condition = alltrue([
      for b in concat([for r in aws_iam_role.machine : r.permissions_boundary], [aws_iam_user.media.permissions_boundary]) :
      b == "arn:aws:iam::123456789012:policy/some-limit"
    ])
    error_message = "A role or the login is without the limit."
  }
}

# ---- What does not fit: 201,000 users and 10,100 messages a second, and 2% in reserve ----

run "refuses_an_unknown_profile" {
  command = plan
  variables {
    profile = "bk400"
  }
  expect_failures = [var.profile]
}

run "refuses_servers_for_too_few_users" {
  command = plan
  variables {
    caps = { server_users = 4661, worker_users = 20600, worker_sends = 1100, worker_calls = 210 }
  }
  expect_failures = [terraform_data.sizes]
}

run "refuses_workers_for_too_few_users" {
  command = plan
  variables {
    caps = { server_users = 9000, worker_users = 20510, worker_sends = 1100, worker_calls = 210 }
  }
  expect_failures = [terraform_data.sizes]
}

run "refuses_workers_that_write_too_little" {
  command = plan
  variables {
    caps = { server_users = 9000, worker_users = 20600, worker_sends = 1030, worker_calls = 210 }
  }
  expect_failures = [terraform_data.sizes]
}

run "bk200_needs_larger_servers" {
  command = plan
  variables {
    profile = "bk200"
    caps    = { server_users = 8917, worker_users = 20600, worker_sends = 1100, worker_calls = 210 }
  }
  expect_failures = [terraform_data.sizes]
}

run "refuses_five_threads" {
  command = plan
  variables {
    chat_threads = 5
  }
  expect_failures = [var.chat_threads]
}

run "takes_the_smallest_caps" {
  command = plan
  variables {
    caps = { server_users = 4662, worker_users = 20511, worker_sends = 1031, worker_calls = 210 }
  }
  assert {
    condition     = output.vcpus == 300
    error_message = "Not the fleet of bk300."
  }
}
