# PostgreSQL and Redis from AWS: each is one server, in the zone of the machines. They are
# not in the vCPUs of the fleet, which counts only our machines: README, "Sizes". No
# backups and no final snapshot: nothing here is worth keeping, and a snapshot
# would cost money after the test.

resource "aws_db_subnet_group" "postgres" {
  name       = "${local.project}-${var.run_id}"
  subnet_ids = [aws_subnet.all["servers"].id, aws_subnet.all["standby"].id]
}

resource "aws_db_parameter_group" "postgres" {
  name   = "${local.project}-${var.run_id}"
  family = "postgres18"

  # Slow statements and long waits for locks go to the log.
  parameter {
    name  = "log_min_duration_statement"
    value = "500"
  }
  parameter {
    name  = "log_lock_waits"
    value = "1"
  }
  # Never the values of a statement: they can be phone numbers. The details of a
  # broken constraint would show them too.
  parameter {
    name  = "log_parameter_max_length"
    value = "0"
  }
  parameter {
    name  = "log_parameter_max_length_on_error"
    value = "0"
  }
  parameter {
    name  = "log_error_verbosity"
    value = "terse"
  }
  # 4 services on each app server, each with up to 20 connections, and some for the control
  # host. They open only as many as they need, but the default of a db.r7g.large, about
  # 1,700, is fewer than they may open. It counts from the first start on.
  parameter {
    name         = "max_connections"
    value        = tostring(4 * 20 * local.size.app + 160)
    apply_method = "pending-reboot"
  }
}

resource "aws_db_instance" "postgres" {
  identifier        = "${local.project}-${var.run_id}"
  engine            = "postgres"
  engine_version    = var.postgres_version
  instance_class    = "db.r7g.large"
  multi_az          = false
  availability_zone = var.zone

  storage_type      = "gp3" # 3000 IOPS and 125 MB/s are included
  allocated_storage = local.postgres_gb
  storage_encrypted = true

  username = "postgres"
  password = random_password.all["postgres_admin"].result

  db_subnet_group_name   = aws_db_subnet_group.postgres.name
  vpc_security_group_ids = [aws_security_group.all["postgres"].id]
  parameter_group_name   = aws_db_parameter_group.postgres.name
  publicly_accessible    = false

  backup_retention_period    = 0
  skip_final_snapshot        = true
  delete_automated_backups   = true
  deletion_protection        = false
  auto_minor_version_upgrade = false
  apply_immediately          = true
}

resource "aws_elasticache_subnet_group" "redis" {
  name       = "${local.project}-${var.run_id}"
  subnet_ids = [aws_subnet.all["servers"].id]
}

# Valkey and not Redis OSS: Presence needs HPEXPIRE, which ElastiCache has only
# in Valkey 9. It is also a fifth cheaper.
resource "aws_elasticache_replication_group" "redis" {
  replication_group_id = "${local.project}-${var.run_id}"
  description          = "Load test"
  engine               = "valkey"
  engine_version       = "9.1"
  parameter_group_name = "default.valkey9" # evicts only keys with an end (volatile-lru), as locally
  node_type            = local.redis_type
  port                 = 6379

  num_cache_clusters          = 1
  automatic_failover_enabled  = false
  multi_az_enabled            = false
  preferred_cache_cluster_azs = [var.zone]

  transit_encryption_enabled = true
  auth_token                 = random_password.all["redis"].result
  at_rest_encryption_enabled = true

  subnet_group_name        = aws_elasticache_subnet_group.redis.name
  security_group_ids       = [aws_security_group.all["redis"].id]
  snapshot_retention_limit = 0
  apply_immediately        = true
}
