import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { Effect } from "effect";
import { Provider, Q, Scalar, Spark, sparkCapabilities } from "ehwhat";

import { checkPortableReport } from "./portable-report.js";

test("the public Spark compute executes fixtures, providers and table writes on Apache Spark", async (t) => {
  const python = process.env.SPARK_TEST_PYTHON;
  if (!python)
    return t.skip("Set SPARK_TEST_PYTHON to a Python with PySpark 4 installed");

  const cwd = await mkdtemp(join(tmpdir(), "ehwhat-spark-"));
  const child = spawn(
    python,
    [fileURLToPath(new URL("./spark-session.py", import.meta.url))],
    {
      cwd,
      env: { ...process.env, SPARK_LOCAL_IP: "127.0.0.1" },
      stdio: ["pipe", "pipe", "inherit"],
    },
  );
  const replies = createInterface({ input: child.stdout })[
    Symbol.asyncIterator
  ]();
  const closed = once(child, "close");
  t.after(async () => {
    child.stdin.end();
    try {
      const [code] = await closed;
      assert.equal(code, 0, "Spark session exited with an error");
    } finally {
      await rm(cwd, { force: true, recursive: true });
    }
  });

  async function requestRows(
    sql: string,
    args: Readonly<Record<string, unknown>>,
  ) {
    child.stdin.write(JSON.stringify({ sql, args }) + "\n");
    const line = await replies.next();
    assert.ok(!line.done, "Spark session ended before replying");
    const response: unknown = JSON.parse(line.value);
    assert.ok(response && typeof response === "object");
    if ("error" in response) throw new Error(String(response.error));
    assert.ok("rows" in response && Array.isArray(response.rows));
    return response.rows;
  }
  const compute = Spark.make(
    (sql, args) => Effect.tryPromise(() => requestRows(sql, args)),
    {
      id: "local",
      dialect: "spark",
      access: "read-write",
      domains: [{ domain: "app", database: "spark_catalog" }],
      capabilities: sparkCapabilities,
    },
  );
  await requestRows(
    "CREATE TABLE spark_catalog.default.ledger (name STRING, amount BIGINT) USING parquet",
    {},
  );

  const amount = 9_223_372_036_854_775_807n;
  const Ledger = Q.relation("Ledger", {
    name: Scalar.nullable(Scalar.text),
    amount: Scalar.nullable(Scalar.int8),
  });
  const ledger = Q.source("app", ["default", "ledger"], Ledger.fields);
  const fixture = Q.values(ledger.fields, [
    { name: "O'Brien", amount },
    { name: "O'Brien", amount: null },
    { name: "Elsewhere", amount: 10n },
  ]);
  const name = Q.param("name", Scalar.text);
  const report = Q.aggregate(
    Q.where(Q.from(Ledger), (r) => Q.eq(r.name, name)),
    () => ({}),
    ({ rows }) => ({
      name,
      total: rows.sum((r) => r.amount),
      average: rows.avg((r) => r.amount),
      present: rows.count((r) => r.amount),
    }),
  );

  await Effect.runPromise(
    Effect.gen(function* () {
      yield* checkPortableReport(compute);
      yield* compute.write(
        yield* compute.plan(Q.insertInto(ledger, fixture)),
        {},
      );
      const partial = Q.values({ name: Scalar.text }, [{ name: "partial" }]);
      yield* compute.write(
        yield* compute.plan(Q.insertInto(ledger, partial)),
        {},
      );
      const inserted = Q.where(Q.table(ledger), (r) => Q.eq(r.name, name));
      assert.deepEqual(yield* compute.run(inserted, { name: "partial" }), [
        { name: "partial", amount: null },
      ]);
      const plan = yield* compute.plan(
        Q.provide(report, Provider.bind(Ledger, Q.table(ledger))),
      );
      assert.deepEqual(yield* compute.exactlyOne(plan, { name: "O'Brien" }), {
        name: "O'Brien",
        total: amount.toString(),
        average: `${amount}.000000000000000000`,
        present: 1n,
      });
      assert.deepEqual(yield* compute.execute(plan, { name: "absent" }), [
        { name: "absent", total: null, average: null, present: 0n },
      ]);

      const ids = Q.values({ id: Scalar.int4 }, [{ id: 2 }, { id: 4 }]);
      const pairs = Q.fullJoin(
        ids,
        ids,
        (l, r) => Q.lt(l.id, r.id),
        (l, r) => ({ l: l.id, r: r.id }),
      );
      const joined = yield* compute.plan(Q.orderBy(pairs, (r) => [Q.asc(r.l)]));
      assert.ok(joined.explanation.definitions.length);
      assert.deepEqual(yield* compute.execute(joined, {}), [
        { l: 2, r: 4 },
        { l: 4, r: null },
        { l: null, r: 2 },
      ]);

      const other = Q.values({ id: Scalar.int4 }, [{ id: 2 }, { id: 5 }]);
      const combined = Q.except(Q.union(ids, other), Q.intersect(ids, other));
      const top = Q.take(
        Q.orderBy(combined, (r) => [Q.desc(r.id)]),
        Q.param("limit", Scalar.int8),
      );
      assert.deepEqual(yield* compute.run(top, { limit: 1n }), [{ id: 5 }]);
      const limitError = yield* Effect.flip(
        compute.run(top, { limit: 2_147_483_648n }),
      );
      assert.ok(
        limitError._tag === "ExecutionError" && limitError.reason === "Input",
      );

      const grouped = Q.groupCount(
        Q.where(other, (r) =>
          Q.inList(r.id, [
            Q.literal(Scalar.int4, 2),
            Q.literal(Scalar.int4, 5),
          ]),
        ),
        (r) => ({ bucket: Q.divide(r.id, Q.literal(Scalar.int4, 3)) }),
        "n",
      );
      const firstBucket = Q.where(grouped, (r) =>
        Q.eq(r.bucket, Q.literal(Scalar.int4, 0)),
      );
      assert.deepEqual(yield* compute.run(firstBucket), [{ bucket: 0, n: 1n }]);

      const empty = Q.values({ id: Scalar.int4 }, []);
      const constant = Q.aggregate(
        empty,
        () => ({}),
        () => ({
          "a`b": Q.literal(Scalar.numeric, "12.123456789012345678"),
        }),
      );
      assert.deepEqual(yield* compute.run(constant), [
        { "a`b": "12.123456789012345678" },
      ]);
    }),
  );
});
