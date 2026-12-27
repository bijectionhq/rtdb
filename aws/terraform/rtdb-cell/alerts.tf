# The alert rules of the cell. The rules of the processes and the keepers are the files in `monitoring/`. Only the cell knows
# which processes have to report, so it renders RtdbPoolSilent for each of them, in place of the rule of that name in the
# file. A process that never sent is then missed too, the alert lasts as long as the silence, and a retired pool raises none.

locals {
  # Followers may be none, so nobody misses them.
  reporting_processes = concat(
    [{ pool = "control", role = "control" }],
    flatten([for pool in sort(tolist(local.serving_pools)) : [for role in ["node", "worker"] : { pool = pool, role = role }]]),
  )
  process_alerts = yamldecode(file("${path.module}/../../../monitoring/rtdb-alerts.yml"))
  pool_alerts = yamldecode(templatefile("${path.module}/../../../monitoring/rtdb-pool-alerts.yml.tftpl", {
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
