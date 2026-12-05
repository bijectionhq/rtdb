use rtdb_store::directory::{Cell, Pool};
use rtdb_value::error::{Anomaly, Result};

use super::{Db, Registers, cas_at, component, due::DueKind, name::NameRecord, read_at};

const DISPOSAL_FORMAT: u32 = 1;
const PAGE_SIZE: usize = 128;

fn requests(cell: &Cell) -> Result<String> {
    component("cell", cell.as_str())?;
    Ok(format!("register-disposal/{cell}/"))
}

fn bindings(cell: &Cell, db: Db) -> Result<String> {
    component("cell", cell.as_str())?;
    Ok(format!("name-bindings/{cell}/{db}/"))
}

impl Registers {
    pub(crate) async fn index_name(&self, cell: &Cell, db: Db, pool: &Pool, name: &str) -> Result<()> {
        component("pool", pool.as_str())?;
        component("name", name)?;
        let key = format!("{}{pool}/{name}", bindings(cell, db)?);
        cas_at(self.shared.objects(), &key, None, &(), DISPOSAL_FORMAT).await?;
        Ok(())
    }

    pub(crate) async fn request_register_disposal(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
        let key = format!("{}{db}", requests(cell)?);
        cas_at(self.shared.objects(), &key, None, pool, DISPOSAL_FORMAT).await?;
        Ok(())
    }

    pub(crate) async fn dispose_register_page(&self, cell: &Cell, after: Option<&str>) -> Result<Option<String>> {
        let objects = self.shared.objects();
        let prefix = requests(cell)?;
        let page = objects.list(&prefix, after, PAGE_SIZE).await?;
        for key in &page {
            let result = async {
                let db = Db(uuid::Uuid::try_parse(&key[prefix.len()..]).map_err(|error| {
                    Anomaly::incorrect("rtdb.directory/register-disposal", format!("Invalid database for register disposal: {error}"))
                })?);
                let Some(request) = read_at::<Pool>(objects, key, DISPOSAL_FORMAT).await? else { return Ok(()) };
                if self.shared.drops().dropped(&request.value, db).await?.is_some() { return Ok(()); }
                self.dispose_registers(cell, &request.value, db).await?;
                objects.delete_tagged(key, &request.tag).await?;
                Ok::<_, Anomaly>(())
            }.await;
            if let Err(error) = result {
                tracing::warn!(%key, code = %error.code, "Could not dispose of database registers");
            }
        }
        Ok(page.last().cloned().filter(|_| page.len() == PAGE_SIZE))
    }

    async fn dispose_registers(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
        let objects = self.shared.objects();
        let prefix = bindings(cell, db)?;
        loop {
            let page = objects.list(&prefix, None, PAGE_SIZE).await?;
            if page.is_empty() { break; }
            for key in &page {
                let (bound_pool, name) = key[prefix.len()..].split_once('/').ok_or_else(||
                    Anomaly::incorrect("rtdb.directory/register-disposal", format!("Invalid database binding: {key}")))?;
                let bound_pool = Pool::new(bound_pool);
                self.dispose_name(cell, &bound_pool, db, name).await?;
                self.shared.named_records().forget_attached_fork(&bound_pool, db).await?;
                if bound_pool != *pool {
                    self.shared.deadlines().forget_slots(&bound_pool, db).await?;
                    self.shared.source_watches().forget(&bound_pool, db).await?;
                }
                self.forget_disposed_timers(&bound_pool, db).await?;
                objects.delete(key).await?;
            }
        }
        let named = self.shared.named_records();
        if let Some(record) = named.named(cell, db).await?
            && let Some(provisioned) = record.value.provisioned
        {
            if named.fork_disposition(&provisioned.pool, db).await?.is_some_and(|record| matches!(record.value,
                rtdb_store::directory::registers::named::ForkDisposition::Discarding { .. }
                | rtdb_store::directory::registers::named::ForkDisposition::Discarded { .. }))
            {
                return Ok(());
            }
            named.forget_attached_fork(&provisioned.pool, db).await?;
        }
        self.forget_disposed_timers(pool, db).await?;
        named.forget_attached_fork(pool, db).await?;
        named.forget_named(cell, db).await?;
        self.shared.terminals().forget_decision(cell, db).await
    }

    async fn forget_disposed_timers(&self, pool: &Pool, db: Db) -> Result<()> {
        let timers = self.timers();
        for marker in timers.markers_of(pool, &db.to_string()).await? {
            if marker.db() == Some(db) && !matches!(marker.kind, DueKind::ForkEdge | DueKind::ForkStaging) {
                timers.clear_disposed(&marker).await?;
            }
        }
        Ok(())
    }

    async fn dispose_name(&self, cell: &Cell, pool: &Pool, db: Db, name: &str) -> Result<()> {
        let names = self.names();
        let routes = self.routes();
        loop {
            let route = routes.entry(cell, name).await?.filter(|route| route.value.route.pool == *pool);
            let Some(observed) = names.name(pool, name).await? else {
                if let Some(route) = route.filter(|route| route.value.claimant == Some(db)) {
                    routes.forget(cell, name, route.value.generation).await?;
                }
                return Ok(());
            };
            if observed.value.database() != db { return Ok(()); }
            if let NameRecord::Retiring { route, .. } = &observed.value {
                if let Some(generation) = route { routes.forget(cell, name, *generation).await?; }
                if names.forget(pool, name, &observed).await? { return Ok(()); }
                continue;
            }
            let retiring = NameRecord::Retiring { db, route: route.map(|route| route.value.generation) };
            names.put_name(pool, name, Some(&observed), &retiring).await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registers::route::Tier;
    use rtdb_store::directory::registers::named::NamedRecord;
    use rtdb_testkit::memory_store::MemoryStore;
    use std::sync::Arc;

    #[tokio::test]
    async fn a_restarted_control_preserves_a_route_recreated_after_the_recorded_generation() {
        let store = Arc::new(MemoryStore::default());
        let node = Registers::new(store.clone());
        let cell = Cell::new("c");
        let pool = Pool::new("p");
        let db = Db(uuid::Uuid::from_u128(1));
        let next = Db(uuid::Uuid::from_u128(2));
        let name = "orders";
        let routes = node.routes();
        let names = node.names();
        node.index_name(&cell, db, &pool, name).await.unwrap();
        routes.claim(&cell, name, &pool, Tier::Standard, Some(db), true).await.unwrap();
        names.put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
        node.shared().named_records().create_named(&cell, db, &NamedRecord::new(name)).await.unwrap();
        node.request_register_disposal(&cell, &pool, db).await.unwrap();
        let generation = routes.entry(&cell, name).await.unwrap().unwrap().value.generation;
        let observed = names.name(&pool, name).await.unwrap().unwrap();
        names.put_name(&pool, name, Some(&observed), &NameRecord::Retiring { db, route: Some(generation) }).await.unwrap();
        routes.forget(&cell, name, generation).await.unwrap();
        routes.claim(&cell, name, &pool, Tier::Standard, Some(next), true).await.unwrap();
        let replacement = routes.entry(&cell, name).await.unwrap().unwrap().tag;

        let control = Registers::new(store);
        control.dispose_register_page(&cell, None).await.unwrap();
        control.dispose_register_page(&cell, None).await.unwrap();
        assert_eq!(routes.entry(&cell, name).await.unwrap().unwrap().tag, replacement);
        assert!(names.name(&pool, name).await.unwrap().is_none());
        assert!(node.shared().named_records().named(&cell, db).await.unwrap().is_none());
    }
}
