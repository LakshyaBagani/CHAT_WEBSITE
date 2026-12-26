# All passwords are made here and are new for every run. They are in Terraform's
# state on the operator's computer, and in the private artifact bucket: one
# folder for each role, which only machines of that role may read (iam.tf). The
# bucket encrypts what it stores, refuses connections without TLS, and deletes
# the folder after 3 days. Nothing secret is in the user data, in fleet.json or
# in an output. Parameter Store is not used, because machines without internet
# would need a paid endpoint to reach it.

resource "random_password" "all" {
  for_each = toset([
    "postgres_admin", "postgres_user", "postgres_group", "postgres_media", "postgres_notification", "postgres_monitor",
    "redis", "otp_pepper", "refresh_key", "turn", "livekit", "grafana", "load_token",
  ])
  length  = 40
  special = false # letters and digits need no quotes, in no file and no address
}

# The key that signs login tokens: ES256, like deploy/scripts/generate-keys.sh.
resource "tls_private_key" "jwt" {
  algorithm   = "ECDSA"
  ecdsa_curve = "P256"
}

locals {
  passwords = { for name, p in random_password.all : name => p.result }

  # What the monitoring agent needs, on every machine.
  agent_env = { LOAD_TOKEN = local.passwords.load_token }

  database_passwords = {
    USER_DB_PASSWORD         = local.passwords.postgres_user
    GROUP_DB_PASSWORD        = local.passwords.postgres_group
    MEDIA_DB_PASSWORD        = local.passwords.postgres_media
    NOTIFICATION_DB_PASSWORD = local.passwords.postgres_notification
  }
  livekit = {
    LIVEKIT_API_KEY    = "loadtest"
    LIVEKIT_API_SECRET = local.passwords.livekit
  }

  # For each role: load.env is read by the load tool, secrets.env by Docker
  # Compose, which hands each container only what it needs.
  secret_files = {
    app = {
      "load.env" = local.agent_env
      "secrets.env" = merge(local.database_passwords, local.livekit, {
        REDIS_PASSWORD = local.passwords.redis
        OTP_PEPPER     = local.passwords.otp_pepper
        REFRESH_KEY    = local.passwords.refresh_key
        TURN_SECRET    = local.passwords.turn
        S3_ACCESS_KEY  = aws_iam_access_key.media.id
        S3_SECRET_KEY  = aws_iam_access_key.media.secret
      })
    }
    cassandra = { "load.env" = local.agent_env }
    kafka     = { "load.env" = local.agent_env }
    media = {
      "load.env" = local.agent_env
      "secrets.env" = merge(local.livekit, {
        REDIS_PASSWORD = local.passwords.redis
        TURN_SECRET    = local.passwords.turn
      })
    }
    worker = { "load.env" = local.agent_env }
    control = {
      "load.env" = merge(local.agent_env, {
        LOAD_REDIS_PASSWORD    = local.passwords.redis
        LOAD_POSTGRES_PASSWORD = local.passwords.postgres_monitor
      })
      "secrets.env" = merge(local.database_passwords, {
        POSTGRES_ADMIN_PASSWORD = local.passwords.postgres_admin
        MONITOR_DB_PASSWORD     = local.passwords.postgres_monitor
        GRAFANA_ADMIN_PASSWORD  = local.passwords.grafana
      })
    }
  }
  secret_objects = merge(concat(
    [
      for role, files in local.secret_files : {
        for name, values in files : "${role}/${name}" => join("", [for k, v in values : "${k}=${v}\n"])
      }
    ],
    # The file names are the id of the key.
    [{
      "app/keys/${var.run_id}.pem"     = tls_private_key.jwt.private_key_pem_pkcs8
      "app/keys/${var.run_id}.pub.pem" = tls_private_key.jwt.public_key_pem
    }],
  )...)
}

resource "aws_s3_object" "secrets" {
  for_each               = nonsensitive(toset(keys(local.secret_objects)))
  bucket                 = var.artifact_bucket
  key                    = "runs/${var.run_id}/secrets/${each.key}"
  content                = local.secret_objects[each.key]
  server_side_encryption = "AES256"
}
