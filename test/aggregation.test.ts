import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect, Schema } from "effect";
import * as Compute from "../src/compute.js";
import * as Q from "../src/query.js";
import * as Scalar from "../src/scalar.js";
import {
  compile,
  postgresCapabilities,
  type PostgresTarget,
} from "../src/planner.js";
import { makeDatabase } from "./database.js";

const target: PostgresTarget = {
  id: "aggregation",
  access: "read-only",
  domains: [],
  capabilities: postgresCapabilities,
};
const textNumber = Scalar.make("text", Schema.NumberFromString);
const fields = {
  team: Scalar.text,
  x: Scalar.nullable(Scalar.int4),
  big: Scalar.int8,
  label: textNumber,
};
const exact = 9_007_199_254_740_993n;
const input = Q.values(fields, [
  { team: "A", x: 2, big: exact, label: 10 },
  { team: "A", x: null, big: exact, label: 9 },
  { team: "B", x: null, big: 0n, label: 0 },
]);

function plan(query: Q.Statement) {
  const result = compile(query.node, target);
  if (result._tag === "Failure") throw result.failure;
  return result.success;
}

test("a grouped pipeline renders the same SQL as the direct calls", async () => {
  const minimum = Q.param("minimum", Scalar.int8);
  const pipeline = input.pipe(
    Q.groupCount((row) => ({ team: row.team }), "n"),
    Q.where((row) => Q.gte(row.n, minimum)),
    Q.orderBy((row) => [Q.asc(row.team)]),
  );
  const counts = Q.groupCount(input, (row) => ({ team: row.team }), "n");
  const eligible = Q.where(counts, (row) => Q.gte(row.n, minimum));
  const direct = Q.orderBy(eligible, (row) => [Q.asc(row.team)]);
  assert.equal(plan(pipeline).sql, plan(direct).sql);

  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, { database: "postgres", target });
        assert.deepEqual(yield* compute.run(pipeline, { minimum: 2n }), [
          { team: "A", n: 2n },
        ]);
      }),
    ),
  );
});

test("group projection decodes exact and nullable aggregates and custom extrema", async () => {
  const report = Q.aggregate(
    input,
    (row) => ({ team: row.team }),
    ({ key, rows }) => ({
      alias: key.team,
      count: rows.count(),
      present: rows.count((row) => row.x),
      sum: rows.sum((row) => row.x),
      mean: rows.avg((row) => row.x),
      total: rows.sum((row) => row.big),
      min: rows.min((row) => row.label),
      max: rows.max((row) => row.label),
      missing: Q.isNull(rows.min((row) => row.x)),
    }),
  );
  const ordered = Q.orderBy(report, (row) => [Q.asc(row.alias)]);
  assert.deepEqual(plan(ordered).explanation.keys, [["alias"]]);
  assert.equal(plan(ordered).explanation.ordering, "total");
  const having = Q.where(report, (row) =>
    Q.eq(row.present, Q.param("n", Scalar.int8)),
  );
  assert.match(plan(having).sql, / HAVING /);

  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, { database: "postgres", target });
        const [a, b] = yield* compute.run(ordered);
        assert.ok(a && b);
        assert.match(a.mean ?? "", /^2(?:\.0+)?$/);
        assert.deepEqual(a, {
          alias: "A",
          count: 2n,
          present: 1n,
          sum: 2n,
          mean: a.mean,
          total: (exact * 2n).toString(),
          min: 10,
          max: 9,
          missing: false,
        });
        assert.deepEqual(b, {
          alias: "B",
          count: 1n,
          present: 0n,
          sum: null,
          mean: null,
          total: "0",
          min: 0,
          max: 0,
          missing: true,
        });
        assert.deepEqual(yield* compute.run(having, { n: 1n }), [a]);
        const combined = Q.aggregate(
          report,
          () => ({}),
          ({ rows }) => ({
            all: rows.sum((row) => row.total),
            greatest: rows.max((row) => row.total),
            labeled: rows.count(() =>
              Q.param("label", Scalar.nullable(Scalar.text)),
            ),
          }),
        );
        assert.deepEqual(yield* compute.run(combined, { label: null }), [
          {
            all: (exact * 2n).toString(),
            greatest: (exact * 2n).toString(),
            labeled: 0n,
          },
        ]);
      }),
    ),
  );
});

test("global, empty and key-only projections preserve group multiplicity through joins and regrouping", async () => {
  const empty = Q.values(fields, []);
  const global = Q.aggregate(
    empty,
    () => ({}),
    () => ({}),
  );
  const emptyStats = Q.aggregate(
    empty,
    () => ({}),
    ({ rows }) => ({
      n: rows.count(),
      present: rows.count((row) => row.x),
      total: rows.sum((row) => row.big),
      mean: rows.avg((row) => row.x),
      min: rows.min((row) => row.label),
      max: rows.max((row) => row.x),
    }),
  );
  const globalLabel = Q.aggregate(
    input,
    () => ({}),
    () => ({ tag: Q.literal(Scalar.int4, 42) }),
  );
  const keyOnly = Q.aggregate(
    input,
    (row) => ({ team: row.team }),
    ({ key }) => ({ alias: key.team }),
  );
  const constants = Q.aggregate(
    input,
    (row) => ({ team: row.team }),
    () => ({}),
  );
  const regrouped = Q.aggregate(
    keyOnly,
    () => ({}),
    ({ rows }) => ({ n: rows.count() }),
  );
  const joined = Q.innerJoin(
    keyOnly,
    input,
    (left, right) => Q.eq(left.alias, right.team),
    (left) => ({ team: left.alias }),
  );
  assert.match(plan(global).sql, /GROUP BY \(\)/);
  assert.equal(plan(global).explanation.cardinality, "exactly-one");
  assert.deepEqual(plan(constants).explanation.keys, []);
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, { database: "postgres", target });
        assert.deepEqual(yield* compute.run(global), [{}]);
        assert.deepEqual(yield* compute.run(emptyStats), [
          { n: 0n, present: 0n, total: null, mean: null, min: null, max: null },
        ]);
        assert.deepEqual(yield* compute.run(globalLabel), [{ tag: 42 }]);
        assert.deepEqual(yield* compute.run(constants), [{}, {}]);
        assert.deepEqual(yield* compute.run(regrouped), [{ n: 2n }]);
        assert.deepEqual(
          yield* compute.run(Q.orderBy(joined, (row) => [Q.asc(row.team)])),
          [{ team: "A" }, { team: "A" }, { team: "B" }],
        );
      }),
    ),
  );
});

test("aggregate scope rejects raw, nested, sibling and captured expressions during planning", () => {
  let leaked = Q.literal(Scalar.text, "");
  const raw = Q.aggregate(
    input,
    (row) => {
      leaked = row.team;
      return { team: row.team };
    },
    () => ({ unbound: leaked }),
  );
  const nested = Q.aggregate(
    input,
    () => ({}),
    ({ rows }) => ({ n: rows.sum(() => rows.count()) }),
  );
  const crossKey = Q.aggregate(
    input,
    (row) => ({ team: row.team }),
    ({ key, rows }) => ({ n: rows.count(() => key.team) }),
  );
  const sibling = Q.aggregate(
    input,
    () => ({}),
    ({ rows }) => ({
      one: rows.count((row) => {
        leaked = row.team;
        return row.team;
      }),
      two: rows.count(() => leaked),
    }),
  );
  let count = Q.literal(Scalar.int8, 0n);
  const valid = Q.aggregate(
    input,
    () => ({}),
    ({ rows }) => {
      count = rows.count();
      return { count };
    },
  );
  const captured = Q.select(valid, () => ({ illegal: count }));
  for (const query of [raw, nested, crossKey, sibling, captured]) {
    const result = compile(query.node, target);
    assert.equal(result._tag, "Failure");
    assert.equal(result.failure.reason, "ScopeEscape");
  }
});

test("a computed group key that matches the count alias fails during planning", async () => {
  const countBy = (field: string) =>
    Q.groupCount(input, (row) => ({ [field]: row.team }), "count");
  const invalid = Q.distinct(countBy("count"));

  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, { database: "postgres", target });
        const error = yield* Effect.flip(compute.plan(invalid));
        assert.equal(error._tag, "PlanningError");
        assert.equal(error.reason, "InvalidExpression");
        assert.deepEqual(error.path, [
          "Distinct",
          "GroupCount",
          "group",
          "count",
        ]);
        assert.deepEqual(
          new Set(yield* compute.run(countBy("team"))),
          new Set([
            { team: "A", count: 2n },
            { team: "B", count: 1n },
          ]),
        );
      }),
    ),
  );
});

test("general aggregates require their capability and validate operator domains at planning", () => {
  assert.throws(
    () =>
      Q.aggregate(
        input,
        () => ({}),
        // @ts-expect-error JavaScript callers can supply a non-function selector.
        ({ rows }) => ({ n: rows.count(false) }),
      ),
    TypeError,
  );
  const unsupported = {
    ...target,
    capabilities: ["values", "groupCount"] as const,
  };
  const counted = Q.aggregate(
    input,
    () => ({}),
    ({ rows }) => ({ n: rows.count() }),
  );
  const legacy = Q.groupCount(input, () => ({}), "n");
  assert.equal(legacy.node._tag, "GroupCount");
  const countNode: Extract<Q.Query["node"], { _tag: "GroupCount" }> =
    legacy.node;
  assert.equal(countNode.countName, "n");
  const failed = compile(counted.node, unsupported);
  assert.equal(failed._tag, "Failure");
  assert.equal(failed.failure.reason, "UnsupportedFeature");
  assert.equal(compile(legacy.node, unsupported)._tag, "Success");

  const opaque = Scalar.make("int4", Schema.Int);
  const invalid = [
    Q.aggregate(
      input,
      () => ({}),
      // @ts-expect-error JavaScript can supply a custom numeric representation.
      ({ rows }) => ({ v: rows.avg(() => Q.literal(opaque, 1)) }),
    ),
    Q.aggregate(
      input,
      () => ({}),
      // @ts-expect-error PostgreSQL has no min(boolean).
      ({ rows }) => ({ v: rows.min(() => Q.literal(Scalar.bool, true)) }),
    ),
  ];
  for (const query of invalid) {
    const result = compile(query.node, target);
    assert.equal(result._tag, "Failure");
    assert.equal(result.failure.reason, "InvalidExpression");
  }
});
