import postgres from "postgres";
import { freshDatabase } from './database.js';
import assert from "assert";

let sql;

afterEach(async () => {
  if (sql) await sql.end()
})

describe("code examples", function () {
  const OID = {
    boolean: 16,
    int64: 20,
    int32: 23,
    text: 25,
    float64: 701,
  };

  const commonPostgresOptions = () => ({
    host: process.env.PG_HOST || "localhost",
    port: process.env.PG_PORT || 5439,
    database: freshDatabase(),
    username: process.env.PG_USER || 'rtdb',
  });

  it("example 1", async () => {
    sql = postgres(commonPostgresOptions());

    await sql`
      INSERT INTO users (_id, name) VALUES
      (${sql.typed(1, OID.int32)}, ${sql.typed("James", OID.text)}),
      (${sql.typed(2, OID.int32)}, ${sql.typed("Jeremy", OID.text)})
    `;

    console.log([...(await sql`SELECT _id, name FROM users`)]);
    // Postgres.js reads bigint IDs as strings by default.
    // => [ { _id: '2', name: 'Jeremy' }, { _id: '1', name: 'James' } ]

    assert.deepStrictEqual(
      [...(await sql`SELECT _id, name FROM users ORDER BY _id`)],
      [
        { _id: "1", name: "James" },
        { _id: "2", name: "Jeremy" },
      ],
    );
  });

  it("example 2", async () => {
    sql = postgres({
      ...commonPostgresOptions(),

      types: {
        // By default, Postgres.js reads int64 as text.
        // Reading as JS number, ensuring no loss of precision:
        int64: {
          from: [20],
          parse: (x) => {
            const res = parseInt(x);
            if (!Number.isSafeInteger(res))
              throw Error(`Could not convert to number: ${x}`);
            return res;
          },
        } /*as unknown as postgres.PostgresType*/, // [add for TypeScript]
      },
    });

    await sql`
      INSERT INTO users (_id, name) RECORDS
        ${sql.json({ _id: 1, name: "James" })},
        ${sql.json({ _id: 2, name: "Jeremy" })}
    `;

    console.log([...(await sql`SELECT _id, name FROM users`)]);

    assert.deepStrictEqual(
      [...(await sql`SELECT _id, name FROM users ORDER BY _id`)],
      [
        { _id: 1, name: "James" },
        { _id: 2, name: "Jeremy" },
      ],
    );
  });
});
