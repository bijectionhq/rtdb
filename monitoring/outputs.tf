variable "logkeeper_root" {
  description = "Path to a Logkeeper checkout at the revision in contracts/telemetry.json."
  type        = string
  nullable    = false
}

locals {
  logkeeper = jsondecode(file("${path.module}/../contracts/telemetry.json")).external_contracts.logkeeper
  rules     = file("${var.logkeeper_root}/${local.logkeeper.upstream_alerts}")
}

output "alert_definitions" {
  description = "RTDB process rules, the pool rule template and Logkeeper's unmodified upstream rules for rtdb-cell."
  value = {
    processes = file("${path.module}/rtdb-alerts.yml")
    pools     = file("${path.module}/rtdb-pool-alerts.yml.tftpl")
    keepers   = local.rules
  }

  precondition {
    condition     = sha256(local.rules) == local.logkeeper.upstream_alerts_sha256
    error_message = "Use the Logkeeper rules from revision ${local.logkeeper.revision}."
  }
}
