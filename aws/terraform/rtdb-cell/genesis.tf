locals {
  genesis_declarations = {
    for database in toset(var.genesis_databases) : "${database.role}/${database.pool_class}" => {
      # The namespace fixes the Terraform instance key and the commissioned database name.
      state_key               = "${database.role}/${var.genesis_pools[database.pool_class].namespace}"
      name                    = "genesis.${var.genesis_pools[database.pool_class].namespace}.${database.role}"
      pool                    = var.genesis_pools[database.pool_class].pool
      creator                 = database.creator
      statement               = database.statement
      stale_work_bound_micros = database.stale_work_bound_micros
      tenant_grants           = database.tenant_grants
      explicit_ceilings       = database.explicit_ceilings
    } if try(database.role != null && contains(keys(var.genesis_pools), database.pool_class), false)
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
