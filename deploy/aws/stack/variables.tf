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

variable "zone_id" {
  description = "The id of zone, like aps1-az0. It names the same place in every account. There is no default: AWS says it."
  type        = string
  validation {
    condition     = can(regex("^[a-z]{3,4}[0-9]-az[0-9]$", var.zone_id))
    error_message = "The id of a zone looks like aps1-az0. Its name, like ap-south-1a, is another thing."
  }
}

variable "standby_zone" {
  description = "Only for an empty subnet, which RDS asks for. Nothing runs there."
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
  description = "Which of the two fleets: bk300 or bk200. Their sizes are in fleet.tf, and nothing here can change them."
  type        = string
  validation {
    condition     = contains(["bk300", "bk200"], var.profile)
    error_message = "Use bk300 or bk200."
  }
}

variable "began" {
  description = "When the first machine of this run was started, in UTC. up.sh says it. Without it nobody could count the money."
  type        = string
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
  nullable = false
}

variable "caps" {
  description = "What one Connection server and one worker take, as somebody has measured it. There is no default: a guess would end the run or make it worthless."
  type = object({
    server_users = number
    worker_users = number
    worker_sends = number
    worker_calls = number
  })
  nullable = false
}

variable "keep_history" {
  description = "Messages stay for 30 days for new devices, and not only until all devices have them."
  type        = bool
  default     = false
}

variable "chat_lanes" {
  description = "Chat sends small calls to one Connection server together: its CHAT_LANES. It is on, as in everything that was measured."
  type        = bool
  default     = true
}

variable "chat_threads" {
  description = "How many threads of Go run at the same time in each Chat server, its GOMAXPROCS. Null: one for each processor, as Go does it."
  type        = number
  default     = null
  validation {
    condition     = var.chat_threads == null ? true : contains([1, 2, 3, 4], var.chat_threads)
    error_message = "Use 1 to 4, or nothing."
  }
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
