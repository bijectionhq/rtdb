# The alert rules of the cell. The caller passes the definitions, which are those of the `monitoring` module of the same revision.
# Only the cell knows which processes have to report, so it renders RtdbPoolSilent for each of them, in place of the rule of
# that name in `processes`. A process that never sent is then missed too, the alert lasts as long as the silence, and a retired
# pool raises none.

variable "alert_definitions" {
  description = <<-EOT
    The `alert_definitions` output of RTDB's `monitoring` module, at the revision of this module (README, "Keeper metrics").
    `processes` and `keepers` are Prometheus rule files. `pools` is a Terraform template of one, over `cell`, the cell's name,
    and `processes`, a list of { pool, role }.
  EOT
  type = object({
    processes = string
    pools     = string
    keepers   = string
  })
  nullable = false
  validation {
    condition = alltrue([for text in [var.alert_definitions.processes, var.alert_definitions.keepers] :
      try(length(yamldecode(text).groups) > 0 && alltrue([for group in yamldecode(text).groups : length(group.rules) > 0]), false)
    ])
    error_message = "Pass the alert_definitions output of RTDB's monitoring module, unchanged."
  }
}

locals {
  # Followers may be none, so nobody misses them.
  reporting_processes = concat(
    [{ pool = "control", role = "control" }],
    flatten([for pool in sort(tolist(local.serving_pools)) : [for role in ["node", "worker"] : { pool = pool, role = role }]]),
  )
  process_alerts = yamldecode(var.alert_definitions.processes)
  pool_alerts = yamldecode(templatestring(var.alert_definitions.pools, {
    cell      = var.cell
    processes = local.reporting_processes
  }))
  rtdb_alerts = yamlencode({ groups = concat(
    [for group in local.process_alerts.groups : merge(group, {
      rules = [for rule in group.rules : rule if rule.alert != "RtdbPoolSilent"]
    })],
    local.pool_alerts.groups,
  ) })
}
