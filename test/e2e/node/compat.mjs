import assert from "node:assert/strict";
import { createClient } from "@libsql/client";
import { connect } from "@tursodatabase/serverless";

const { URL: url, TOKEN: authToken, RO_TOKEN: roToken } = process.env;
assert(url && authToken && roToken, "URL, TOKEN and RO_TOKEN are required");

async function rejects(fn, what) {
  let err;
  try {
    await fn();
  } catch (e) {
    err = e;
  }
  assert(err, `${what}: expected an error`);
  return err;
}

async function libsqlClient() {
  const c = createClient({ url, authToken });
  await c.execute("CREATE TABLE lc (id INTEGER PRIMARY KEY, name TEXT)");

  const ins = await c.execute({ sql: "INSERT INTO lc (id, name) VALUES (?, ?)", args: [1, "alice"] });
  assert.equal(ins.rowsAffected, 1);
  const sel = await c.execute({ sql: "SELECT name FROM lc WHERE id = ?", args: [1] });
  assert.equal(sel.rows[0].name, "alice");

  await c.batch(
    [
      { sql: "INSERT INTO lc (id, name) VALUES (?, ?)", args: [2, "bob"] },
      "INSERT INTO lc (id, name) VALUES (3, 'carol')",
    ],
    "write",
  );
  let n = await c.execute("SELECT COUNT(*) AS n FROM lc");
  assert.equal(Number(n.rows[0].n), 3);

  const tx = await c.transaction("write");
  await tx.execute("INSERT INTO lc (id, name) VALUES (4, 'dave')");
  await tx.commit();
  n = await c.execute("SELECT COUNT(*) AS n FROM lc");
  assert.equal(Number(n.rows[0].n), 4);

  const tx2 = await c.transaction("write");
  await tx2.execute("INSERT INTO lc (id, name) VALUES (5, 'erin')");
  await tx2.rollback();
  n = await c.execute("SELECT COUNT(*) AS n FROM lc");
  assert.equal(Number(n.rows[0].n), 4);

  await rejects(() => c.execute("VACUUM INTO '/tmp/e2e-node-escape.db'"), "VACUUM INTO");
  c.close();

  const ro = createClient({ url, authToken: roToken });
  n = await ro.execute("SELECT COUNT(*) AS n FROM lc");
  assert.equal(Number(n.rows[0].n), 4);
  await rejects(() => ro.execute("INSERT INTO lc (id, name) VALUES (9, 'x')"), "read-only insert");
  ro.close();
}

async function serverless() {
  const conn = connect({ url, authToken });
  await conn.exec("CREATE TABLE sl (id INTEGER PRIMARY KEY, v TEXT)");
  await conn.run("INSERT INTO sl (id, v) VALUES (?, ?)", [1, "one"]);
  await conn.batch([
    "INSERT INTO sl (id, v) VALUES (2, 'two')",
    { sql: "INSERT INTO sl (id, v) VALUES (?, ?)", args: [3, "three"] },
  ]);

  const rows = await (await conn.prepare("SELECT id, v FROM sl ORDER BY id")).all();
  assert.equal(rows.length, 3);
  assert.equal(rows[2].v, "three");

  const streamed = [];
  for await (const row of (await conn.prepare("SELECT id, v FROM sl ORDER BY id")).iterate()) {
    streamed.push(row.v);
  }
  assert.deepEqual(streamed, ["one", "two", "three"]);

  await rejects(() => conn.exec("VACUUM INTO '/tmp/e2e-node-escape.db'"), "VACUUM INTO");

  const roConn = connect({ url, authToken: roToken });
  const roRows = await (await roConn.prepare("SELECT id FROM sl")).all();
  assert.equal(roRows.length, 3);
  await rejects(() => roConn.run("INSERT INTO sl (id, v) VALUES (9, 'x')"), "read-only insert");
}

await libsqlClient();
console.log("@libsql/client: ok");
await serverless();
console.log("@tursodatabase/serverless: ok");
