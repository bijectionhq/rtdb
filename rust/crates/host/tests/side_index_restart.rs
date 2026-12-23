#![recursion_limit = "256"]

//! A side-index read whose object was collected mid-read fails `MissingObject`; the session restarts the read and the
//! client sees the exact answer (Pass K K-18, owed back from the deleted `IndexAccess` port).

mod fixtures;
#[path = "wire_support/mod.rs"]
mod support;

use std::sync::{Arc, atomic::Ordering};

use rtdb_auth::AuthConfig;
use rtdb_pgwire::ServerConfig;
use support::{Client, Running, rows, tags};

#[tokio::test]
async fn a_query_whose_side_index_file_is_collected_mid_read_restarts_and_returns_the_exact_answer() {
    let (files, side_indexes) = fixtures::lost_file::losing_search();
    let running = Running::start_with_services(ServerConfig::default(), AuthConfig::InsecureLocalRoot, move |services| {
        services.side_indexes = Arc::new(side_indexes);
    })
    .await;
    let mut client = Client::connect(&running.server, None).await;
    assert!(!tags(&client.query("CREATE SEARCH INDEX notes_title ON notes (title)").await).contains(&b'E'));
    assert_eq!(tags(&client.query("INSERT INTO notes (_id, title) VALUES (1, 'note one'), (2, 'note two')").await), b"CZ");
    running.flush().await;
    let query = "SELECT title FROM notes WHERE MATCH(title, 'note') ORDER BY _id";
    let expected = [vec![Some(b"note one".to_vec())], vec![Some(b"note two".to_vec())]];
    let unarmed = client.query(query).await;
    assert!(!tags(&unarmed).contains(&b'E'), "the unarmed query failed: {unarmed:?}");
    assert_eq!(rows(&unarmed), expected, "unarmed");
    assert_eq!(files.lost.load(Ordering::SeqCst), 0);

    files.arm();
    let frames = client.query(query).await;
    assert!(!tags(&frames).contains(&b'E'), "the simple query restarted rather than failing: {frames:?}");
    assert_eq!(rows(&frames), expected, "simple query");
    assert_eq!(files.lost.load(Ordering::SeqCst), 1);

    client.parse("notes", query, &[]).await;
    client.send(b'H', &[]).await;
    client.through(b'1').await;
    files.arm();
    client.bind("notes", "notes").await;
    client.execute("notes", 0).await;
    client.send(b'S', &[]).await;
    let frames = client.through(b'Z').await;
    assert!(!tags(&frames).contains(&b'E'), "the portal restarted rather than failing: {frames:?}");
    assert_eq!(rows(&frames), expected, "extended query, the file lost as the portal opened");
    assert_eq!(files.lost.load(Ordering::SeqCst), 2);

    drop(client);
    running.stop().await;
}
