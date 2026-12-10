locals {
  pool_classes = jsondecode(file("${path.module}/../rtdb-pool/pool-classes.json")).classes

  genesis_declarations = {
    for database in toset(var.genesis_databases) : "${database.role}/${database.pool_class}" => {
      name = "genesis.${database.pool_class}.${database.role}"
      pool = lookup(var.genesis_pools, database.pool_class, null)
    } if try(database.role != null && database.pool_class != null, false)
  }

  genesis_databases = {
    for key, database in local.genesis_declarations : key => {
      database_id = random_uuid.genesis_database[key].result
      name        = database.name
      pool        = database.pool
    }
  }
}

resource "random_uuid" "genesis_database" {
  for_each = local.genesis_declarations
}
