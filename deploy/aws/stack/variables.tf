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
  default = "ap-south-1"
}

variable "zone" {
  description = "Everything that talks a lot is in this zone, because traffic between zones costs money."
  type        = string
  default     = "ap-south-1a"
}

variable "standby_zone" {
  description = "Only for the second copies of PostgreSQL and Redis."
  type        = string
  default     = "ap-south-1b"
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
  description = "Sets all sizes below: pilot, core, climb, break250, break250x or axes250. See fleet.tf."
  type        = string
  validation {
    condition     = contains(["pilot", "core", "climb", "break250", "break250x", "axes250"], var.profile)
    error_message = "Use pilot, core, climb, break250, break250x or axes250."
  }
}

variable "began" {
  description = "When the first machine of this run was started, in UTC. up.sh says it. Only axes250 needs it, to count its money."
  type        = string
  default     = null
}

variable "spent" {
  description = "What earlier runs with this profile have cost, in USD with tax. up.sh says it."
  type        = number
  default     = 0
}

variable "approval" {
  description = "What the owner of the account has approved. up.sh takes it from settings.env and prices.json; three of the six have no value in this repo."
  type = object({
    soft_budget_usd                    = number
    approved_max_cost_usd              = number
    nominal_runtime_seconds            = number
    approved_max_runtime_seconds       = number
    guaranteed_cleanup_reserve_seconds = number
    cleanup_cost_reserve_usd           = number
  })
  default = null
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
  description = "Replaces the number of the profile. With break250 each worker holds 19,444 connections, with break250x 43,750; 16,700 were tried on one computer."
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

variable "generation" {
  description = "Of all machines: 7g (Graviton3) or 8g (Graviton4). Null: 8g for break250x, 7g for the others. 7g is the way out if the zone has too few of the newer ones."
  type        = string
  default     = null
  validation {
    condition     = var.generation == null ? true : contains(["7g", "8g"], var.generation)
    error_message = "Use 7g or 8g."
  }
}

variable "storage_mode" {
  description = "How the Chat service writes to Cassandra, for the whole life of the cluster. today: each change is a conditional batch. split: ticks and finished tasks are plain writes. journal: only what a user sends is a conditional batch."
  type        = string
  default     = "journal"
  validation {
    condition     = contains(["today", "split", "journal"], var.storage_mode)
    error_message = "Use today, split or journal."
  }
}

# ---- Cassandra on an r7g.xlarge or r8g.xlarge: 4 processors, 32 GB. First guesses, which
# only a run on such machines can confirm. ----

variable "cassandra_concurrent_writes" {
  description = "Threads that write, on each node. They do not work, they wait for the commit log: 32, the default of Cassandra, were all taken while processors and disk still had room."
  type        = number
  default     = 128
}

variable "cassandra_request_threads" {
  description = "Requests that a node works on at the same time, its native_transport_max_threads. Each write keeps one until it is confirmed. Two Chat servers for each node, with up to 128 calls each, need 256; with break250x 86 are enough. The default is 128."
  type        = number
  default     = 256
}

variable "cassandra_heap_gb" {
  description = "Memory of Java, of the 32 GB of a node. The rest is for the page cache and what is outside the heap."
  type        = number
  default     = 12
}

variable "postgres_version" {
  description = "As in deploy/compose.yaml. Another 18.x, if RDS does not offer this one in the region."
  type        = string
  default     = "18.7"
}

variable "permissions_boundary" {
  description = "The name of a policy of this account that limits every role and login made here. Some accounts let one make roles only with such a limit. Null: none."
  type        = string
  default     = null
}
