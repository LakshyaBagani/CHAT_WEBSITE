# The machines. They are made last: they cost the most, and could do nothing
# before the databases are there, which takes 10 to 15 minutes.

# The newest Amazon Linux 2023 for ARM. Each image knows only the packages of its
# own date, so the Docker version is fixed by it too.
data "aws_ssm_parameter" "image" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

resource "aws_key_pair" "operator" {
  key_name   = "${local.project}-${var.run_id}"
  public_key = var.ssh_public_key
}

resource "aws_instance" "node" {
  for_each      = local.nodes
  ami           = nonsensitive(data.aws_ssm_parameter.image.value)
  instance_type = each.value.type

  subnet_id                   = aws_subnet.all[each.value.subnet].id
  private_ip                  = each.value.ip
  associate_public_ip_address = each.value.role == "control"
  vpc_security_group_ids      = [aws_security_group.all[each.value.role].id]

  key_name             = aws_key_pair.operator.key_name
  iam_instance_profile = aws_iam_instance_profile.machine[each.value.role].name
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }

  # Switching off means deleting. See the timer in user-data.sh.tftpl.
  instance_initiated_shutdown_behavior = "terminate"
  disable_api_termination              = false

  root_block_device {
    volume_type           = "gp3"
    volume_size           = local.system_gb + local.logs_gb
    delete_on_termination = true
  }
  dynamic "ebs_block_device" {
    for_each = { for i, d in each.value.disks : substr("fghijk", i, 1) => d }
    content {
      device_name           = "/dev/sd${ebs_block_device.key}"
      volume_type           = "gp3"
      volume_size           = ebs_block_device.value.gb
      iops                  = ebs_block_device.value.iops
      throughput            = ebs_block_device.value.mbps
      delete_on_termination = true
    }
  }

  # The disks get these while they are made. Tags of a single disk are added
  # afterwards, and until then the guard could not find it.
  volume_tags = merge(local.tags, { Name = "${local.project}-${each.key}" })

  user_data_replace_on_change = true
  user_data = templatefile("${path.module}/user-data.sh.tftpl", {
    name       = each.key
    region     = var.region
    bucket     = var.artifact_bucket
    run_id     = var.run_id
    expires_at = var.expires_at
    calendar   = formatdate("YYYY-MM-DD hh:mm:ss 'UTC'", var.expires_at)
  })

  tags = { Name = "${local.project}-${each.key}", role = each.value.role }

  # A newer image must not replace the machines when up.sh is repeated.
  lifecycle {
    ignore_changes = [ami]
  }

  depends_on = [
    terraform_data.sizes,
    aws_db_instance.postgres,
    aws_elasticache_replication_group.redis,
    aws_iam_role_policy.machine,
    aws_iam_user_policy.media,
    aws_route_table_association.all,
    aws_iam_role_policy.answer,
    aws_vpc_endpoint.s3,
    aws_vpc_endpoint.orders,
    aws_vpc_security_group_ingress_rule.orders,
    aws_vpc_security_group_egress_rule.network,
    aws_vpc_security_group_egress_rule.s3,
    aws_vpc_security_group_ingress_rule.all,
    aws_s3_object.secrets,
    aws_s3_object.fleet,
    aws_s3_object.hosts,
  ]
}

# ---- What the machines read at their first start ----

locals {
  deploy = "${path.module}/../.."
  host_files = merge(
    { for f in fileset("${path.module}/../hosts", "**") : f => "${path.module}/../hosts/${f}" if !endswith(f, "_test.py") && !strcontains(f, "__pycache__") },
    # The files of the local setup, as they are. render.py changes on the machine
    # what must differ.
    {
      "local/envoy.yaml"               = "${local.deploy}/envoy/envoy.yaml"
      "local/keyspace.cql"             = "${local.deploy}/cassandra/keyspace.cql"
      "local/livekit.yaml"             = "${local.deploy}/livekit/livekit.yaml"
      "local/topics.txt"               = "${local.deploy}/kafka/topics.txt"
      "local/kafka-init.sh"            = "${local.deploy}/kafka/init.sh"
      "local/postgres-init.sh"         = "${local.deploy}/postgres/init.sh"
      "local/alerts.yaml"              = "${local.deploy}/observability/alerts.yaml"
      "local/dashboards/files.yaml"    = "${local.deploy}/observability/provisioning/dashboards/dashboards.yaml"
      "local/prices.json"              = "${path.module}/../prices.json"
      "local/dashboards/services.json" = "${local.deploy}/observability/dashboards/services.json"
    },
  )
}

resource "aws_s3_object" "hosts" {
  for_each    = local.host_files
  bucket      = var.artifact_bucket
  key         = "${local.run_folder}/hosts/${each.key}"
  source      = each.value
  source_hash = filemd5(each.value)
}

resource "aws_s3_object" "fleet" {
  bucket       = var.artifact_bucket
  key          = "${local.run_folder}/fleet.json"
  content      = jsonencode(local.fleet)
  content_type = "application/json"
}
