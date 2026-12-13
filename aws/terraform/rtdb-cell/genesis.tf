locals {
  pool_classes = jsondecode(file("${path.module}/../rtdb-pool/pool-classes.json")).classes

  # These namespaces fix the Terraform instance keys and commissioned database names.
  genesis_namespaces = {
    cell         = "cell"
    installation = "tenant"
  }

  genesis_declarations = {
    for database in toset(var.genesis_databases) : "${database.role}/${database.pool_class}" => {
      state_key = "${database.role}/${local.genesis_namespaces[database.pool_class]}"
      name      = "genesis.${local.genesis_namespaces[database.pool_class]}.${database.role}"
      pool      = lookup(var.genesis_pools, database.pool_class, null)
      creator   = database.creator
      tenant_grants = database.tenant_grants
    } if try(database.role != null && contains(keys(local.genesis_namespaces), database.pool_class), false)
  }

  genesis_databases = {
    for key, database in local.genesis_declarations : key => {
      database_id = random_uuid.genesis_database[database.state_key].result
      name        = database.name
      pool        = database.pool
    }
  }
}

resource "random_uuid" "genesis_database" {
  for_each = toset([for database in values(local.genesis_declarations) : database.state_key])
}
