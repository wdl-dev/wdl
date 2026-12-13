async function resetTable(db, ddl, table) {
  await db.exec(`${ddl}; delete from ${table};`);
}

async function blobParams(env) {
  await resetTable(env.DB, "create table if not exists blobs (id text primary key, data blob)", "blobs");

  await env.DB.prepare("insert into blobs (id, data) values (?, ?)")
    .bind("array-buffer", new Uint8Array([0, 1, 2, 127, 255]).buffer)
    .run();
  const source = new Uint8Array([10, 20, 30, 40]);
  const typedArrayInsert = env.DB.prepare("insert into blobs (id, data) values (?, ?)")
    .bind("typed-array", source.subarray(1, 3));
  source.fill(99);
  await typedArrayInsert.run();

  const rows = await env.DB.prepare(`
    select id, hex(data) as hex, length(data) as size
    from blobs
    order by id
  `).all();
  const selected = await env.DB.prepare("select data from blobs where id = ?").bind("array-buffer").first("data");
  const raw = await env.DB.prepare("select data from blobs where id = ?").bind("typed-array").raw();
  return {
    rows: rows.results,
    selectedBlob: {
      isUint8Array: selected instanceof Uint8Array,
      bytes: Array.from(selected),
    },
    rawBlob: {
      isUint8Array: raw[0][0] instanceof Uint8Array,
      bytes: Array.from(raw[0][0]),
    },
  };
}

async function rawEdges(env) {
  await resetTable(env.DB, "create table if not exists raw_edges (id text primary key, value integer)", "raw_edges");
  await env.DB.batch([
    env.DB.prepare("insert into raw_edges (id, value) values (?, ?)").bind("r1", 1),
    env.DB.prepare("insert into raw_edges (id, value) values (?, ?)").bind("r2", null),
  ]);

  const statement = env.DB.prepare("select id, value from raw_edges order by id");
  return {
    defaultRows: await statement.raw(),
    namedRows: await statement.raw({ columnNames: true }),
    emptyRows: await env.DB.prepare("select id, value from raw_edges where id = ?").bind("missing").raw(),
    emptyNamedRows: await env.DB.prepare("select id, value from raw_edges where id = ?").bind("missing").raw({ columnNames: true }),
  };
}

async function batchError(env) {
  await resetTable(env.DB, "create table if not exists batch_items (id text primary key, body text)", "batch_items");
  try {
    await env.DB.batch([
      env.DB.prepare("insert into batch_items (id, body) values (?, ?)").bind("b1", "kept only if commit succeeds"),
      env.DB.prepare("insert into batch_items (id, body) values (?, ?)").bind("b1", "duplicate"),
      env.DB.prepare("insert into batch_items (id, body) values (?, ?)").bind("b2", "should not run"),
    ]);
  } catch (err) {
    const rows = await env.DB.prepare("select * from batch_items order by id").all();
    return {
      error: {
        name: err.name,
        message: err.message,
        code: err.code,
        category: err.category,
        retryable: err.retryable,
        statementIndex: err.statementIndex,
        causeCode: err.causeCode,
      },
      rows: rows.results,
    };
  }
  return { error: null, rows: (await env.DB.prepare("select * from batch_items").all()).results };
}

async function sqlDefaults(env) {
  await resetTable(env.DB,
    "create table if not exists allowed_defaults (id integer, stamp text default CURRENT_TIMESTAMP, value integer default 7)",
    "allowed_defaults");
  await env.DB.prepare("insert into allowed_defaults(id) values (1)").run();
  const allowed = await env.DB.prepare("select stamp, value from allowed_defaults").first();

  let error = null;
  try {
    await env.DB.prepare(
      "create table blocked_defaults (id integer, value text default (sqlite_version()))"
    ).run();
    await env.DB.prepare("insert into blocked_defaults(id) values (1)").run();
  } catch (err) {
    error = {
      name: err.name,
      code: err.code,
      category: err.category,
      retryable: err.retryable,
    };
  }
  const tableExists = await env.DB.prepare(
    "select count(*) as count from sqlite_master where name = ?"
  ).bind("blocked_defaults").first("count");
  const blockedRows = tableExists
    ? await env.DB.prepare("select count(*) as count from blocked_defaults").first("count")
    : 0;
  return { allowed, error, blockedRows };
}

async function sqliteValueLimit(env) {
  await resetTable(env.DB, "create table if not exists large_values (value blob)", "large_values");
  // Values are generated inside SQLite, so the query body stays tiny and cannot
  // bound them.
  const limit = 8 * 1024 * 1024;
  const insert = async (expression, size) => {
    try {
      await env.DB.prepare(`insert into large_values(value) values (${expression})`).bind(size).run();
      return await env.DB.prepare("select length(value) as length from large_values").first("length");
    } catch (err) {
      return { name: err.name, code: err.code, category: err.category, message: err.message };
    } finally {
      await env.DB.prepare("delete from large_values").run();
    }
  };
  return {
    blobAtLimit: await insert("zeroblob(?)", limit),
    blobOverLimit: await insert("zeroblob(?)", limit + 64),
    textAtLimit: await insert("hex(zeroblob(?))", limit / 2),
    textOverLimit: await insert("hex(zeroblob(?))", limit / 2 + 32),
  };
}

async function cursorRelease(env) {
  const db = env.DB;
  await db.exec("CREATE TABLE cursor_probe (id INTEGER PRIMARY KEY, value TEXT)");
  const inserted = await db.prepare("INSERT INTO cursor_probe(value) VALUES ('value'), ('second') RETURNING id").run();
  const errors = [];
  for (const [setup, query] of [
    [
      "WITH RECURSIVE rows(n) AS (SELECT 3 UNION ALL SELECT n+1 FROM rows WHERE n<65538) INSERT INTO cursor_probe(id) SELECT n FROM rows",
      "SELECT id FROM cursor_probe ORDER BY id",
    ],
    [
      "INSERT INTO cursor_probe(id) VALUES (1), (2), (3), (4), (5)",
      "SELECT zeroblob(4194304) FROM cursor_probe ORDER BY id",
    ],
  ]) {
    await db.exec(setup);
    try { await db.prepare(query).all(); }
    catch (error) { errors.push(error.code); }
    await db.exec("DROP TABLE cursor_probe; CREATE TABLE cursor_probe (id INTEGER PRIMARY KEY, value TEXT)");
  }
  const rows = await db.prepare("INSERT INTO cursor_probe(value) VALUES ('next') RETURNING id, value").all();
  await db.prepare("SELECT * FROM cursor_probe").run();
  await db.exec("DROP TABLE cursor_probe");
  return {
    errors, changes: inserted.meta.changes, lastRowId: inserted.meta.last_row_id,
    returned: rows.results, returnedChanges: rows.meta.changes,
  };
}

async function execSelectDrop(env, separator) {
  const db = env.DB;
  await db.exec("CREATE TABLE exec_cursor_probe (id INTEGER PRIMARY KEY); INSERT INTO exec_cursor_probe VALUES (1), (2), (3)");
  const selected = await db.exec(`SELECT * FROM exec_cursor_probe;${separator}DROP TABLE exec_cursor_probe`);
  const remaining = await db.prepare("SELECT count(*) AS n FROM sqlite_master WHERE name = 'exec_cursor_probe'").first("n");
  return { selectedCount: selected.count, remaining };
}

async function execReturningInsert(env, separator) {
  const db = env.DB;
  await db.exec("CREATE TABLE exec_cursor_probe (id INTEGER PRIMARY KEY)");
  const inserted = await db.exec(`INSERT INTO exec_cursor_probe VALUES (1), (2) RETURNING id;${separator}INSERT INTO exec_cursor_probe VALUES (3)`);
  let rollbackError = null;
  try {
    await db.exec("INSERT INTO exec_cursor_probe VALUES (4) RETURNING id; INSERT INTO missing_exec_table VALUES (5)");
  } catch (error) {
    rollbackError = error.code;
  }
  const rows = await db.prepare("SELECT id FROM exec_cursor_probe ORDER BY id").all();
  await db.exec("DROP TABLE exec_cursor_probe");
  return { insertedCount: inserted.count, rollbackError, rows: rows.results };
}

const worker = {
  async fetch(request, env) {
    const url = new URL(request.url);
    const op = url.searchParams.get("op");
    if (op === "blob") return Response.json(await blobParams(env));
    if (op === "raw") return Response.json(await rawEdges(env));
    if (op === "batch-error") return Response.json(await batchError(env));
    if (op === "sql-defaults") return Response.json(await sqlDefaults(env));
    if (op === "sqlite-value-limit") return Response.json(await sqliteValueLimit(env));
    if (op === "cursor-release") return Response.json(await cursorRelease(env));
    const separator = url.searchParams.has("newline") ? "\n" : " ";
    if (op === "exec-select-drop") return Response.json(await execSelectDrop(env, separator));
    if (op === "exec-returning-insert") return Response.json(await execReturningInsert(env, separator));
    return new Response("unknown D1 compat op", { status: 400 });
  },
  get test() {
    if (this !== worker) throw new Error("default export accessor receiver changed");
    return undefined;
  },
  get unrelated() {
    throw new Error("unrelated default export getter evaluated");
  },
};

export default Object.freeze(worker);
