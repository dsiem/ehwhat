import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { Context, Effect, Layer, Schema, Stream } from "effect";
import { SqlClient } from "effect/sql";
import { Compute, Q, Scalar, duckdbCapabilities } from "ehwhat";
import { makeClient } from "ehwhat/duckdb";
import { checkPortableReport } from "./portable-report.js";
import { fixtureLeaderboard } from "../examples/leaderboard.js";

class Reports extends Context.Service<
  Reports,
  Compute.Compute<"reports", "duckdb">
>()("test/DuckDBReports") {}

const target = {
  dialect: "duckdb",
  id: "reports",
  access: "read-write",
  domains: [{ domain: "sales", database: "memory" }],
  capabilities: duckdbCapabilities,
} as const;
const config = { database: "memory", target };
const setup = Effect.gen(function* () {
  const sql = yield* makeClient();
  return { sql, compute: Compute.make(sql, config) };
});

test("a portable report plans and executes on DuckDB", () =>
  Effect.runPromise(
    Effect.scoped(
      Effect.flatMap(setup, ({ compute }) => checkPortableReport(compute)),
    ),
  ));

test("DuckDB stream consumers can use their transaction and roll back its writes", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, compute } = yield* setup;
        yield* sql.unsafe("CREATE TABLE items (id INTEGER NOT NULL)");
        const items = Q.source("sales", ["main", "items"], { id: Scalar.int4 });
        const plan = yield* compute.plan(
          Q.orderBy(Q.table(items), (row) => [Q.asc(row.id)]),
        );
        const transaction = sql.withTransaction(
          Effect.gen(function* () {
            yield* sql.unsafe("INSERT INTO items VALUES (1), (2)");
            const first = yield* compute.stream(plan, {}).pipe(
              Stream.take(1),
              Stream.mapEffect(({ id }) =>
                sql.unsafe("INSERT INTO items VALUES ($1) RETURNING id", [
                  id + 2,
                ]),
              ),
              Stream.runCollect,
              Effect.timeout("5 seconds"),
            );
            assert.deepEqual(first, [[{ id: 3 }]]);
            const reads = yield* Effect.all(
              [
                Stream.runCollect(compute.stream(plan, {})),
                compute.execute(plan, {}),
              ],
              { concurrency: "unbounded" },
            );
            assert.deepEqual(reads[0], [{ id: 1 }, { id: 2 }, { id: 3 }]);
            assert.deepEqual(reads[1], reads[0]);
            return yield* Effect.fail("rollback requested");
          }),
        );
        assert.equal(yield* Effect.flip(transaction), "rollback requested");
        assert.deepEqual(yield* compute.execute(plan, {}), []);
      }),
    ),
  );
});

test("DuckDB runs the parameterized leaderboard through the compute layer, stream and prepared handle", async () => {
  const layer = Compute.layer(Reports, config).pipe(
    Layer.provide(Layer.effect(SqlClient.SqlClient, makeClient())),
  );
  const tenant = "O'Reilly";
  const report = fixtureLeaderboard(
    [
      { id: 8, name: "Ravi", tenant },
      { id: 2, name: "Mei", tenant: "east" },
    ],
    [
      { userId: 8, tenant },
      { userId: 8, tenant },
      { userId: 2, tenant: "east" },
    ],
  );
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const compute = yield* Reports;
        const plan = yield* compute.plan(report);
        assert.equal(plan.explanation.dialect, "duckdb");
        assert.ok(!plan.sql.includes(tenant));
        const input = { tenantId: tenant, limit: 1 };
        const expected = [{ userId: 8, name: "Ravi", orderCount: 2n }];
        assert.deepEqual(yield* compute.execute(plan, input), expected);
        assert.deepEqual(
          yield* Stream.runCollect(compute.stream(plan, input)),
          expected,
        );
        const handle = yield* Effect.scoped(
          Effect.gen(function* () {
            const prepared = yield* compute.prepare(plan);
            assert.deepEqual(yield* prepared.execute(input), expected);
            assert.deepEqual(
              yield* prepared.execute({ tenantId: "east", limit: 2 }),
              [{ userId: 2, name: "Mei", orderCount: 1n }],
            );
            return prepared;
          }),
        );
        const closed = yield* Effect.flip(handle.execute(input));
        assert.ok(
          closed instanceof Compute.ExecutionError &&
            closed.reason === "Closed",
        );
      }),
    ).pipe(Effect.provide(layer)),
  );
});

test("DuckDB decodes exact integer and decimal arithmetic and rejects lossy inputs", async () => {
  const unit = Q.values({}, [{}]);
  const amount = Q.select(unit, () => ({ n: Q.param("n", Scalar.numeric) }));
  const numbers = Q.values({ n: Scalar.int8 }, [
    { n: 9_007_199_254_740_993n },
    { n: 9_007_199_254_740_994n },
  ]);
  const stats = Q.aggregate(
    numbers,
    () => ({}),
    ({ rows }) => ({
      mean: rows.avg((r) => r.n),
      total: rows.sum((r) => r.n),
    }),
  );
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const plan = yield* compute.plan(amount);
        assert.deepEqual(
          yield* compute.exactlyOne(plan, {
            n: "-9999999999999999999999999999e-9",
          }),
          {
            n: "-9999999999999999999.999999999",
          },
        );
        for (const n of ["1e19", "1e-10", "NaN", "Infinity"]) {
          const error = yield* Effect.flip(compute.execute(plan, { n }));
          assert.ok(
            error instanceof Compute.ExecutionError && error.reason === "Input",
          );
        }
        assert.deepEqual(yield* compute.run(stats), [
          {
            mean: "9007199254740993.500000000",
            total: "18014398509481987",
          },
        ]);
        const operations = Q.select(unit, () => ({
          integer: Q.divide(
            Q.literal(Scalar.int4, -7),
            Q.literal(Scalar.int4, 2),
          ),
          decimal: Q.divide(
            Q.literal(Scalar.numeric, "1"),
            Q.literal(Scalar.numeric, "3"),
          ),
        }));
        assert.deepEqual(yield* compute.run(operations), [
          { integer: -3, decimal: "0.333333333" },
        ]);
      }),
    ),
  );
});

test("DuckDB returning inserts commit only after cardinality and decoding succeed", async () => {
  const fields = { id: Scalar.int4, name: Scalar.text };
  const names = Q.source("sales", ["main", 'people"list'], fields, [["id"]]);
  const rows = Q.values(fields, [
    { id: 1, name: "Mei" },
    { id: 2, name: "Ravi" },
  ]);
  const returning = Q.insertInto(names, rows, (row) => ({
    ...row,
    tag: Q.param("tag", Scalar.text),
  }));
  const numberAsText = Scalar.make("text", Schema.FiniteFromString);
  const decodeFailure = Q.insertInto(names, rows, (row) => ({
    n: Q.reinterpret(row.name, numberAsText),
  }));
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, compute } = yield* setup;
        yield* sql.unsafe(
          `CREATE TABLE "people""list" (id INTEGER PRIMARY KEY, name VARCHAR NOT NULL DEFAULT 'anonymous')`,
        );
        const plan = yield* compute.plan(returning);
        assert.ok(
          (yield* Effect.flip(
            compute.exactlyOne(plan, { tag: "ok" }),
          )) instanceof Compute.CardinalityError,
        );
        const decode = yield* Effect.flip(
          compute.execute(yield* compute.plan(decodeFailure), {}),
        );
        assert.ok(
          decode instanceof Compute.ExecutionError &&
            decode.reason === "Decode",
        );
        const nested = yield* sql.withTransaction(
          Effect.flip(compute.execute(plan, { tag: "ok" })),
        );
        assert.ok(
          nested instanceof Compute.ExecutionError &&
            nested.reason === "SessionConflict",
        );
        assert.deepEqual(yield* compute.run(Q.table(names)), []);
        assert.deepEqual(yield* compute.execute(plan, { tag: "ok" }), [
          { id: 1, name: "Mei", tag: "ok" },
          { id: 2, name: "Ravi", tag: "ok" },
        ]);
        const empty = Q.values(fields, []);
        yield* compute.write(
          yield* compute.plan(Q.insertInto(names, empty)),
          {},
        );
        const namesOnly = Q.select(Q.table(names), (row) => ({
          name: row.name,
        }));
        const both = Q.union(
          namesOnly,
          Q.values({ name: Scalar.text }, [{ name: "Ravi" }]),
        );
        assert.deepEqual(
          yield* compute.run(Q.orderBy(both, (r) => [Q.asc(r.name)])),
          [{ name: "Mei" }, { name: "Ravi" }],
        );
        const partial = Q.take(
          Q.values({ id: Scalar.int4 }, [{ id: 3 }]),
          Q.param("limit", Scalar.int8),
        );
        const insert = yield* compute.plan(
          Q.insertInto(names, partial, (r) => r),
        );
        assert.deepEqual(yield* compute.exactlyOne(insert, { limit: 1n }), {
          id: 3,
          name: "anonymous",
        });
      }),
    ),
  );
});

test("numeric inserts honor the destination column's precision and scale", async () => {
  const prices = Q.source("sales", ["main", "prices"], {
    price: Scalar.numeric,
  });
  const input = Q.select(Q.values({}, [{}]), () => ({
    price: Q.param("price", Scalar.numeric),
  }));
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, compute } = yield* setup;
        yield* sql.unsafe("CREATE TABLE prices(price DECIMAL(12,2) NOT NULL)");
        const insert = yield* compute.plan(Q.insertInto(prices, input));
        yield* compute.write(insert, { price: "1.23" });
        assert.equal(
          (yield* Effect.flip(compute.write(insert, { price: "1.235" })))._tag,
          "SqlError",
        );
        assert.deepEqual(yield* compute.run(Q.table(prices)), [
          { price: "1.23" },
        ]);
      }),
    ),
  );
});

test("DuckDB preserves precision across mixed-scale set operands and remainders", async () => {
  const fields = { n: Scalar.numeric };
  const raw = Q.table(Q.source("sales", ["main", "precise"], fields));
  const other = Q.values(fields, [{ n: "1" }]);
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, compute } = yield* setup;
        yield* sql.unsafe("CREATE TABLE precise(n DECIMAL(38,25) NOT NULL)");
        yield* sql.unsafe(
          "INSERT INTO precise VALUES (1.0000000000000000000000001)",
        );
        const union = Q.orderBy(Q.union(raw, other), (row) => [Q.asc(row.n)]);
        assert.deepEqual(yield* compute.run(union), [
          { n: "1.0000000000000000000000000" },
          { n: "1.0000000000000000000000001" },
        ]);
        const remainder = Q.select(raw, (row) => ({
          n: Q.mod(row.n, Q.literal(Scalar.numeric, "0.1")),
        }));
        assert.deepEqual(yield* compute.run(remainder), [
          { n: "0.0000000000000000000000001" },
        ]);
      }),
    ),
  );
});

test("a DuckDB file persists after scope exit and supports streaming after reopening read-only", async (t) => {
  const folder = await mkdtemp(join(tmpdir(), "ehwhat-duckdb-"));
  t.after(() => rm(folder, { recursive: true, force: true }));
  const file = join(folder, "reports.duckdb");
  const source = Q.source("sales", ["main", "numbers"], { n: Scalar.int4 });
  const fileConfig = {
    database: "reports",
    target: { ...target, domains: [{ domain: "sales", database: "reports" }] },
  };
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const sql = yield* makeClient(file);
        yield* sql.unsafe("CREATE TABLE numbers(n INTEGER NOT NULL)");
        yield* sql.unsafe("INSERT INTO numbers SELECT range FROM range(5000)");
      }),
    ),
  );
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const sql = yield* makeClient(file, { access_mode: "READ_ONLY" });
        const compute = Compute.make(sql, fileConfig);
        const query = Q.orderBy(Q.table(source), (r) => [Q.asc(r.n)]);
        const plan = yield* compute.plan(query);
        assert.deepEqual(
          yield* Stream.runCollect(
            compute.stream(plan, {}).pipe(Stream.take(2)),
          ),
          [{ n: 0 }, { n: 1 }],
        );
        assert.equal(yield* Stream.runCount(compute.stream(plan, {})), 5000);
        const insert = Q.insertInto(
          source,
          Q.values(source.fields, [{ n: 5001 }]),
        );
        assert.equal(
          (yield* Effect.flip(compute.plan(insert)))._tag,
          "CatalogError",
        );
      }),
    ),
  );
});
