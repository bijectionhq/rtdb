# The size of what every pool shares: the control replicas, the ingress and the keepers. A tier sizes all three, and an
# input that states a size replaces the tier's for that size alone. A pool's size is its class's (pools.tf).

variable "capacity_tier" {
  description = <<-EOT
    The size of the cell's shared services, a tier of `capacity-tiers.json`: `standard` or `large`. It gives every size
    that `control_tasks`, `ingress_tasks` and `keepers` do not state. A tier of another keeper size changes the keepers'
    launch template, so refresh the keepers one zone at a time after it (README, "Keepers").
  EOT
  type        = string
  default     = "standard"
  nullable    = false
  validation {
    condition     = contains(keys(jsondecode(file("${path.module}/capacity-tiers.json")).tiers), var.capacity_tier)
    error_message = "Name a capacity tier of capacity-tiers.json."
  }
}

locals {
  capacity      = jsondecode(file("${path.module}/capacity-tiers.json")).tiers[var.capacity_tier]
  control_tasks = { for name, value in local.capacity.control : name => coalesce(var.control_tasks[name], value) }
  ingress_tasks = { for name, value in local.capacity.ingress : name => coalesce(var.ingress_tasks[name], value) }
  keeper_hosts = {
    per_zone      = coalesce(var.keepers.per_zone, local.capacity.keepers.per_zone)
    instance_type = coalesce(var.keepers.instance_type, local.capacity.keepers.instance_type)
  }
}
