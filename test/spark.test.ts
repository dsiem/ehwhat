import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect } from "effect";
import { Compute, Q, Scalar, Spark, sparkCapabilities } from "ehwhat";

const target = {
  id: "reports",
  dialect: "spark",
  access: "read-only",
  domains: [{ domain: "reports", database: "spark_catalog" }],
  capabilities: sparkCapabilities,
} as const;

test("Spark reuses one named binding across a plan and decodes each execution", () => {
  const calls: Spark.Parameters[] = [];
  const spark = Spark.make((sql, args) => {
    calls.push(args);
    assert.equal(sql.match(/:p1\b/g)?.length, 2);
    return Effect.succeed([{ id: args.p1, copy: args.p1 }]);
  }, target);
  const id = Q.param("customer id", Scalar.int8);
  const query = Q.select(Q.values({}, [{}]), () => ({ id, copy: id }));
  const plan = Effect.runSync(spark.plan(query));
  assert.equal(plan.explanation.dialect, "spark");
  assert.deepEqual(
    plan.explanation.parameters.map((p) => p.name),
    ["customer id"],
  );
  for (const value of [0n, 9_007_199_254_740_993n]) {
    assert.deepEqual(
      Effect.runSync(spark.exactlyOne(plan, { "customer id": value })),
      {
        id: value,
        copy: value,
      },
    );
  }
  assert.deepEqual(calls, [{ p1: "0" }, { p1: "9007199254740993" }]);
});

test("Spark rejects inputs that round or violate keys before submitting SQL", () => {
  const spark = Spark.make(
    () => Effect.die("Unexpected SQL execution"),
    target,
  );
  const query = Q.select(Q.values({}, [{}]), () => ({
    n: Q.param("n", Scalar.numeric),
  }));
  const plan = Effect.runSync(spark.plan(query));
  for (const n of [
    "1e20",
    "9e-19",
    "0.1000000000000000001",
    "NaN",
    "-Infinity",
  ]) {
    const error = Effect.runSync(Effect.flip(spark.execute(plan, { n })));
    assert.ok(error instanceof Compute.ExecutionError);
    assert.equal(error.reason, "Input");
    assert.match(error.message, /DECIMAL\(38,18\)/);
  }
  const duplicate = Q.values(
    { n: Scalar.numeric },
    [{ n: "010.00" }, { n: "1e1" }],
    [["n"]],
  );
  assert.match(
    Effect.runSync(Effect.flip(spark.run(duplicate))).message,
    /Duplicate fixture key/,
  );
});

test("Spark enforces plan ownership, access and engine capabilities", () => {
  const execute = () => Effect.succeed([]);
  const spark = Spark.make(execute, target);
  const writable = Spark.make(execute, { ...target, access: "read-write" });
  const rows = Q.values({ n: Scalar.int4 }, [{ n: 1 }]);
  const table = Q.source("reports", ["default", "out"], rows.fields);
  const original = Effect.runSync(spark.plan(rows));
  assert.equal(
    Effect.runSync(Effect.flip(writable.execute(original, {}))).reason,
    "WrongTarget",
  );
  const insert = Effect.runSync(
    Effect.flip(spark.plan(Q.insertInto(table, rows))),
  );
  assert.equal(insert._tag, "PlanningError");
  if (insert._tag === "PlanningError")
    assert.equal(insert.reason, "ReadOnlyTarget");
  const returning = Effect.runSync(
    Effect.flip(writable.planDynamic(Q.insertInto(table, rows, (r) => r))),
  );
  assert.equal(returning._tag, "PlanningError");
  if (returning._tag === "PlanningError")
    assert.equal(returning.reason, "UnsupportedFeature");
  const substituted = Q.select(rows, (r) => ({
    "${spark.sql.shuffle.partitions}": r.n,
  }));
  const identifier = Effect.runSync(Effect.flip(spark.plan(substituted)));
  assert.equal(identifier._tag, "PlanningError");
  if (identifier._tag === "PlanningError")
    assert.equal(identifier.reason, "InvalidIdentifier");
});
