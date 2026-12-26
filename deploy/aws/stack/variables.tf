variable "account_id" {
  description = "The only account in which this may run."
  type        = string
  validation {
    condition     = can(regex("^[0-9]{12}$", var.account_id))
    error_message = "An account id has 12 digits."
  }
}

variable "region" {
  type    = string
  default = "ap-southeast-2"
}

variable "zone" {
  description = "Everything that talks a lot is in this zone, because traffic between zones costs money."
  type        = string
  default     = "ap-southeast-2a"
}

variable "standby_zone" {
  description = "Only for the second copies of PostgreSQL and Redis."
  type        = string
  default     = "ap-southeast-2b"
}

variable "run_id" {
  description = "The same as in the guard stack. The guard deletes only what has this exact tag."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9]{2,15}$", var.run_id))
    error_message = "3 to 16 small letters and digits, a letter first."
  }
}

variable "expires_at" {
  description = "The same as in the guard stack, in UTC, like 2026-12-31T18:00:00Z."
  type        = string
  validation {
    condition     = can(regex("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$", var.expires_at)) && can(timeadd(var.expires_at, "0s"))
    error_message = "Must be a UTC time like 2026-12-31T18:00:00Z."
  }
}

variable "artifact_bucket" {
  description = "Output artifact_bucket of the guard stack."
  type        = string
}

variable "operator_cidr" {
  description = "The only addresses that may log in to the control host, like 203.0.113.7/32."
  type        = string
  validation {
    condition     = can(cidrhost(var.operator_cidr, 0)) && try(tonumber(split("/", var.operator_cidr)[1]) >= 24, false)
    error_message = "Must be a small IPv4 range, /24 to /32."
  }
}

variable "ssh_public_key" {
  description = "The operator's public key, for the user ec2-user on all machines."
  type        = string
  validation {
    condition     = can(regex("^(ssh-ed25519|ssh-rsa|ecdsa-sha2-nistp256) ", var.ssh_public_key))
    error_message = "Must be a public key in the OpenSSH form."
  }
}

# ---- The size of the fleet ----

variable "profile" {
  description = "Sets all sizes below: pilot, core, climb or break250. See fleet.tf."
  type        = string
  validation {
    condition     = contains(["pilot", "core", "climb", "break250"], var.profile)
    error_message = "Use pilot, core, climb or break250."
  }
}

variable "app_servers" {
  description = "Replaces the number of the profile. Each server takes 30,000 connections."
  type        = number
  default     = null
}

variable "chat_shards" {
  description = "Replaces the number of the profile. At most one for each app server, and at least one for every two."
  type        = number
  default     = null
}

variable "cassandra_nodes" {
  description = "Replaces the number of the profile."
  type        = number
  default     = null
}

variable "media_servers" {
  description = "Replaces the number of the profile."
  type        = number
  default     = null
}

variable "chat_workers" {
  description = "Replaces the number of the profile. Each worker holds up to 16,667 connections."
  type        = number
  default     = null
}

variable "media_workers" {
  description = "Replaces the number of the profile."
  type        = number
  default     = null
}

variable "media_worker_type" {
  description = "Replaces the machine type of the profile."
  type        = string
  default     = null
}

variable "permissions_boundary" {
  description = "The name of a policy of this account that limits every role and login made here. Some accounts let one make roles only with such a limit. Null: none."
  type        = string
  default     = null
}
