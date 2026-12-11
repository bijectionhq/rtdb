import assert from 'node:assert/strict';
import postgres from 'postgres';

it('binds a value and reads the returned row over PostgreSQL wire', async () => {
  const sql = postgres({
    host: process.env.PG_HOST || '127.0.0.1',
    port: Number(process.env.PG_PORT || 5432),
    database: process.env.PG_DATABASE || 'rtdb',
    username: process.env.PG_USER || 'rtdb',
    fetch_types: false
  });

  try {
    const [row] = await sql`SELECT ${42}::integer AS value`;
    assert.equal(row.value, 42);
  } finally {
    await sql.end();
  }
});
