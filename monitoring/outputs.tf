# The alert definitions of this revision, for a root that deploys a cell (README, "Keeper metrics"). The module has no resource
# and no input: a root passes its output to the `alert_definitions` of `rtdb-cell`, which adds what only the cell knows.

output "alert_definitions" {
  description = "The texts of the alert rules: `processes` for RTDB's processes, `pools` the template of the rules over the pools that a cell declares, and `keepers` for Logkeeper's keepers."
  value = {
    processes = file("${path.module}/rtdb-alerts.yml")
    pools     = file("${path.module}/rtdb-pool-alerts.yml.tftpl")
    keepers   = file("${path.module}/logkeeper-alerts.yml")
  }
}
