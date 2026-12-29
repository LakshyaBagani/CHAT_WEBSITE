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
  profile         = "pilot"
  approval        = { soft_budget_usd = 100, approved_max_cost_usd = 150, nominal_runtime_seconds = 21600, approved_max_runtime_seconds = 28800, guaranteed_cleanup_reserve_seconds = 3600, cleanup_cost_reserve_usd = 10 }
}

# ---- The six profiles: each makes what prices.json counts. check.sh uses these
# runs by their names. ----

run "pilot" {
  command = apply
  assert {
    condition = { for id, n in output.bill : id => n if n > 0 } == {
      for l in jsondecode(file("../prices.json")).lines : l.id => l.quantity.pilot if l.counted == "fleet" && l.quantity.pilot > 0
    }
    error_message = "Not the quantities of prices.json: ${jsonencode(output.bill)}"
  }
  assert {
    condition     = output.vcpus == 68 && length(output.fleet.hosts) == 18
    error_message = "The README says 18 machines and 68 vCPUs."
  }
}

run "core" {
  command = apply
  variables {
    profile = "core"
  }
  assert {
    condition = { for id, n in output.bill : id => n if n > 0 } == {
      for l in jsondecode(file("../prices.json")).lines : l.id => l.quantity.core if l.counted == "fleet" && l.quantity.core > 0
    }
    error_message = "Not the quantities of prices.json: ${jsonencode(output.bill)}"
  }
  assert {
    condition     = output.vcpus == 104 && length(output.fleet.hosts) == 24
    error_message = "The README says 24 machines and 104 vCPUs."
  }
}

run "climb" {
  command = apply
  variables {
    profile = "climb"
  }
  assert {
    condition = { for id, n in output.bill : id => n if n > 0 } == {
      for l in jsondecode(file("../prices.json")).lines : l.id => l.quantity.climb if l.counted == "fleet" && l.quantity.climb > 0
    }
    error_message = "Not the quantities of prices.json: ${jsonencode(output.bill)}"
  }
  assert {
    condition     = output.vcpus == 116 && length(output.fleet.hosts) == 27
    error_message = "The README says 27 machines and 116 vCPUs."
  }
}

run "break250" {
  command = apply
  variables {
    profile = "break250"
  }
  assert {
    condition = { for id, n in output.bill : id => n if n > 0 } == {
      for l in jsondecode(file("../prices.json")).lines : l.id => l.quantity.break250 if l.counted == "fleet" && l.quantity.break250 > 0
    }
    error_message = "Not the quantities of prices.json: ${jsonencode(output.bill)}"
  }
  assert {
    condition     = output.vcpus == 196 && length(output.fleet.hosts) == 46
    error_message = "The README says 46 machines and 196 vCPUs."
  }
  assert {
    condition     = length(output.fleet.shards) == 12
    error_message = "One shard for each app server."
  }
}

run "break250x" {
  command = apply
  variables {
    profile = "break250x"
  }
  assert {
    condition = { for id, n in output.bill : id => n if n > 0 } == {
      for l in jsondecode(file("../prices.json")).lines : l.id => l.quantity.break250x if l.counted == "fleet" && l.quantity.break250x > 0
    }
    error_message = "Not the quantities of prices.json: ${jsonencode(output.bill)}"
  }
  assert {
    condition     = output.vcpus == 196 && length(output.fleet.hosts) == 47
    error_message = "The README says 47 machines and 196 vCPUs."
  }
  assert {
    condition     = length(output.fleet.shards) == 12 && length([for h in output.fleet.hosts : h if h.role == "cassandra"]) == 18
    error_message = "12 shards and 18 Cassandra nodes."
  }
  assert {
    condition     = output.fleet.profile == "break250"
    error_message = "The load tool has no plan with the name ${output.fleet.profile}."
  }
  assert {
    condition     = alltrue([for i in aws_instance.node : can(regex("^[cmr]8g[.]", i.instance_type))])
    error_message = "All machines must be of the 8g generation."
  }
  assert {
    condition     = length(distinct([for h in output.fleet.hosts : h.ip])) == 47
    error_message = "Two machines have the same address."
  }
}

run "break250x_with_the_older_machines" {
  command = apply
  variables {
    profile    = "break250x"
    generation = "7g"
  }
  assert {
    condition     = alltrue([for i in aws_instance.node : can(regex("^[cmr]7g[.]", i.instance_type))]) && output.vcpus == 196
    error_message = "All machines must be of the 7g generation."
  }
  assert {
    condition     = length(setsubtract(keys(output.bill), [for l in jsondecode(file("../prices.json")).lines : l.id])) == 0
    error_message = "prices.json does not have every line of ${jsonencode(output.bill)}"
  }
}

run "axes250" {
  command = apply
  variables {
    profile = "axes250"
    began   = "2026-12-26T15:30:00Z"
    spent   = 1.5
  }
  assert {
    condition = { for id, n in output.bill : id => n if n > 0 } == {
      for l in jsondecode(file("../prices.json")).lines : l.id => l.quantity.axes250 if l.counted == "fleet" && l.quantity.axes250 > 0
    }
    error_message = "Not the quantities of prices.json: ${jsonencode(output.bill)}"
  }
  assert {
    condition = { for kind in distinct([for i in aws_instance.node : "${i.tags.role} ${i.instance_type}"]) :
      kind => length([for i in aws_instance.node : i if "${i.tags.role} ${i.instance_type}" == kind]) } == {
      "app c7g.xlarge"       = 12
      "cassandra r7g.xlarge" = 12
      "kafka m7g.xlarge"     = 3
      "media c7g.large"      = 2
      "worker c7g.xlarge"    = 15
      "worker c7g.2xlarge"   = 3
      "control m7g.xlarge"   = 1
    }
    error_message = "Not the planned machines: ${jsonencode(output.bill)}"
  }
  assert {
    condition     = output.vcpus == 200 && length(output.fleet.hosts) == 48 && length(distinct([for h in output.fleet.hosts : h.ip])) == 48
    error_message = "The README says 48 machines and 200 vCPUs, each with an address of its own."
  }
  assert {
    condition     = output.fleet.shards == [for i in range(12) : "s${i}"]
    error_message = "One shard for each app server."
  }
  assert {
    condition = alltrue([
      for name, i in aws_instance.node : toset([for d in i.ebs_block_device : d.volume_size]) == toset([320, 25]) if i.tags.role == "cassandra"
    ])
    error_message = "Each Cassandra node has a disk for data and one of 25 GB for the commit log."
  }
  assert {
    condition     = output.fleet.profile == "axes250" && output.fleet.budget.began == "2026-12-26T15:30:00Z" && output.fleet.budget.spent == 1.5 && output.fleet.budget.bill == output.bill && output.fleet.budget.approval == var.approval
    error_message = "The control host could not count the money."
  }
}

run "axes250_refuses_other_app_servers" {
  command = plan
  variables {
    profile     = "axes250"
    began       = "2026-12-26T15:30:00Z"
    app_servers = 11
  }
  expect_failures = [terraform_data.sizes]
}

run "axes250_refuses_other_chat_shards" {
  command = plan
  variables {
    profile     = "axes250"
    began       = "2026-12-26T15:30:00Z"
    chat_shards = 11
  }
  expect_failures = [terraform_data.sizes]
}

run "axes250_refuses_other_cassandra_nodes" {
  command = plan
  variables {
    profile         = "axes250"
    began           = "2026-12-26T15:30:00Z"
    cassandra_nodes = 11
  }
  expect_failures = [terraform_data.sizes]
}

run "axes250_refuses_other_media_servers" {
  command = plan
  variables {
    profile       = "axes250"
    began         = "2026-12-26T15:30:00Z"
    media_servers = 1
  }
  expect_failures = [terraform_data.sizes]
}

run "axes250_refuses_other_chat_workers" {
  command = plan
  variables {
    profile      = "axes250"
    began        = "2026-12-26T15:30:00Z"
    chat_workers = 14
  }
  expect_failures = [terraform_data.sizes]
}

run "axes250_refuses_other_media_workers" {
  command = plan
  variables {
    profile       = "axes250"
    began         = "2026-12-26T15:30:00Z"
    media_workers = 2
  }
  expect_failures = [terraform_data.sizes]
}

run "axes250_refuses_other_media_worker_type" {
  command = plan
  variables {
    profile           = "axes250"
    began             = "2026-12-26T15:30:00Z"
    media_worker_type = "c7g.xlarge"
  }
  expect_failures = [terraform_data.sizes]
}

run "axes250_refuses_other_generation" {
  command = plan
  variables {
    profile    = "axes250"
    began      = "2026-12-26T15:30:00Z"
    generation = "8g"
  }
  expect_failures = [terraform_data.sizes]
}


run "axes250_refuses_to_count_without_a_beginning" {
  command = plan
  variables {
    profile = "axes250"
  }
  expect_failures = [terraform_data.sizes]
}

run "axes250_refuses_to_start_without_an_approval" {
  command = plan
  variables {
    profile  = "axes250"
    began    = "2026-12-26T15:30:00Z"
    approval = null
  }
  expect_failures = [terraform_data.sizes]
}

run "axes250_may_take_the_approved_time" {
  command = plan
  variables {
    profile    = "axes250"
    began      = "2026-12-26T15:30:00Z"
    expires_at = timeadd(timestamp(), "479m")
  }
  assert {
    condition     = output.vcpus == 200
    error_message = "Not the fleet of axes250."
  }
}

run "axes250_refuses_more_than_the_approved_time" {
  command = plan
  variables {
    profile    = "axes250"
    began      = "2026-12-26T15:30:00Z"
    expires_at = timeadd(timestamp(), "482m")
  }
  expect_failures = [terraform_data.sizes]
}

# ---- Repairs: two orders, for the programs of the backend, and no other right ----

run "axes250_can_repair" {
  command = apply
  variables {
    profile = "axes250"
    began   = "2026-12-26T15:30:00Z"
  }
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
    condition = { for s in jsondecode(aws_iam_role_policy.order[0].policy).Statement : s.Sid => flatten([s.Action]) } == {
      OnlyTheseOrders   = ["ssm:SendCommand"]
      OnlyTheseMachines = ["ssm:SendCommand"]
      Look              = ["ssm:DescribeInstanceInformation", "ssm:GetCommandInvocation", "ssm:ListCommands"]
    }
    error_message = "The control host has another right."
  }
  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.order[0].policy).Statement :
      !strcontains(jsonencode(s.Resource), "*") && (s.Sid == "OnlyTheseOrders" ? length(s.Resource) == 2 :
        length(s.Resource) == 29 && s.Condition.StringEquals["ssm:resourceTag/run_id"] == var.run_id && s.Condition.StringEquals["ssm:resourceTag/role"] == ["app", "cassandra", "kafka", "media"]
      ) if contains(flatten([s.Action]), "ssm:SendCommand")
    ])
    error_message = "An order could go to a machine outside of the backend of this run, or be another one."
  }
  assert {
    condition = keys(aws_iam_role_policy.answer) == ["app", "cassandra", "kafka", "media"] && alltrue(flatten([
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
      keys(aws_vpc_security_group_ingress_rule.orders) == ["app", "cassandra", "control", "kafka", "media"] &&
      alltrue([for r in aws_vpc_security_group_ingress_rule.orders : r.from_port == 443 && r.to_port == 443 && r.cidr_ipv4 == null])
    )
    error_message = "Not the way to Systems Manager, or one for more machines."
  }
}

run "the_other_profiles_repair_nothing" {
  command = apply
  assert {
    condition     = output.fleet.repair == null && length(aws_ssm_document.repair) + length(aws_iam_role_policy.answer) + length(aws_iam_role_policy.order) + length(aws_vpc_endpoint.orders) == 0
    error_message = "Only axes250 repairs."
  }
}

# ---- Money: everything goes away by itself ----

run "every_machine_can_be_deleted" {
  command = apply
  variables {
    profile = "break250"
  }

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

# ---- Other sizes ----

run "sizes_can_be_changed" {
  command = apply
  variables {
    app_servers     = 9
    chat_shards     = 5
    cassandra_nodes = 6
    chat_workers    = 3
    media_workers   = 0
  }
  assert {
    condition     = output.bill["app/c7g.xlarge"] == 9 && output.bill["cassandra/r7g.xlarge"] == 6 && !contains(keys(output.bill), "media-worker/c7g.xlarge")
    error_message = "The variables do not replace the profile: ${jsonencode(output.bill)}"
  }
  assert {
    condition     = output.fleet.shards == ["s0", "s1", "s2", "s3", "s4"]
    error_message = "Five shards were asked for."
  }
}

run "refuses_more_than_200_vcpus" {
  command = plan
  variables {
    profile      = "break250"
    chat_workers = 20
  }
  expect_failures = [terraform_data.sizes]
}

run "journal_is_the_default" {
  command = apply
  assert {
    condition     = output.fleet.storage_mode == "journal" && output.fleet.cassandra == { concurrent_writes = 128, request_threads = 256, heap_gb = 12 }
    error_message = "Not the settings of the README: ${jsonencode([output.fleet.storage_mode, output.fleet.cassandra])}"
  }
}

run "refuses_an_unknown_storage_mode" {
  command = plan
  variables {
    storage_mode = "yesterday"
  }
  expect_failures = [var.storage_mode]
}

run "refuses_more_shards_than_servers" {
  command = plan
  variables {
    chat_shards = 7
  }
  expect_failures = [terraform_data.sizes]
}

run "refuses_a_server_without_a_shard" {
  command = plan
  variables {
    app_servers = 13
  }
  expect_failures = [terraform_data.sizes]
}

run "refuses_servers_that_do_not_fit_into_groups" {
  command = plan
  variables {
    app_servers = 5
    chat_shards = 5
  }
  expect_failures = [terraform_data.sizes]
}

run "refuses_two_cassandra_nodes" {
  command = plan
  variables {
    cassandra_nodes = 2
  }
  expect_failures = [terraform_data.sizes]
}

run "refuses_more_cassandra_nodes_than_addresses" {
  command = plan
  variables {
    cassandra_nodes = 21
  }
  expect_failures = [terraform_data.sizes]
}

run "refuses_an_unknown_generation" {
  command = plan
  variables {
    generation = "9g"
  }
  expect_failures = [var.generation]
}

run "refuses_more_than_six_hours" {
  command = plan
  variables {
    expires_at = timeadd(timestamp(), "361m")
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

run "refuses_the_whole_internet" {
  command = plan
  variables {
    operator_cidr = "0.0.0.0/0"
  }
  expect_failures = [var.operator_cidr]
}
