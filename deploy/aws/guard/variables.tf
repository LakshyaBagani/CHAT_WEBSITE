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

variable "run_id" {
  description = "The run that the switch watches. Only things with this exact tag are deleted."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9]{2,15}$", var.run_id))
    error_message = "3 to 16 small letters and digits, a letter first."
  }
}

variable "expires_at" {
  description = "When the deleting starts, in UTC, like 2026-12-31T18:00:00Z."
  type        = string
  validation {
    condition     = can(regex("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$", var.expires_at)) && can(timeadd(var.expires_at, "0s"))
    error_message = "Must be a UTC time like 2026-12-31T18:00:00Z."
  }
}

variable "permissions_boundary" {
  description = "The name of a policy of this account that limits every role and login made here. Some accounts let one make roles only with such a limit. Null: none."
  type        = string
  default     = null
}
