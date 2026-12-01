import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect, Schema } from "effect";
import { Compute, Q, Scalar, postgresCapabilities } from "../src/index.js";
import { compile } from "../src/planner.js";
import { makeDatabase } from "./database.js";

const target = {
  id: "reports",
  access: "read-only",
  domains: [],
  capabilities: postgresCapabilities,
} as const;
const ids = (...values: number[]) =>
  Q.values(
    { id: Scalar.int4 },
    values.map((id) => ({ id })),
  );

test("SQL fields exclude symbol metadata on fixtures, declarations, and tables", () => {
  const metadata = Symbol("metadata");
  const shape = { id: Scalar.int4, [metadata]: Scalar.text };
  const rows = Q.values(shape, [{ id: 1, [metadata]: "note" }]);
  const logical = Q.relation("Rows", shape);
  const physical = Q.source("db", ["public", "rows"], shape);
  for (const fields of [rows.fields, logical.fields, physical.fields]) {
    assert.deepEqual(Reflect.ownKeys(fields), ["id"]);
  }
});

test("outer joins preserve unmatched rows, apply operand filters first, and pad computed columns", async () => {
  const left = ids(1, 2, 4);
  const numberAsText = Scalar.make("text", Schema.FiniteFromString);
  const right = Q.select(
    Q.where(ids(2, 2, 3, 4), (r) => Q.lt(r.id, Q.param("max", Scalar.int4))),
    (r) => ({ id: r.id, label: Q.literal(numberAsText, 10) }),
  );
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, { database: "postgres", target });
        for (const [join, keepLeft, keepRight] of [
          [Q.leftJoin, true, false],
          [Q.rightJoin, false, true],
          [Q.fullJoin, true, true],
        ] as const) {
          const pairs = join(
            left,
            right,
            (l, r) => Q.eq(l.id, r.id),
            (l, r) => ({
              l: l.id,
              r: r.id,
              label: r.label,
              missing: Q.isNull(r.id),
            }),
          );
          const ordered = Q.orderBy(pairs, (p) => [Q.asc(p.l), Q.asc(p.r)]);
          const match = { l: 2, r: 2, label: 10, missing: false };
          assert.deepEqual(yield* compute.run(ordered, { max: 4 }), [
            ...(keepLeft
              ? [{ l: 1, r: null, label: null, missing: true }]
              : []),
            match,
            match,
            ...(keepLeft
              ? [{ l: 4, r: null, label: null, missing: true }]
              : []),
            ...(keepRight
              ? [{ l: null, r: 3, label: 10, missing: false }]
              : []),
          ]);
        }
        const inequality = Q.fullJoin(
          ids(2, 4),
          ids(1, 3),
          (l, r) => Q.lt(l.id, r.id),
          (l, r) => ({ l: l.id, r: r.id }),
        );
        assert.deepEqual(
          yield* compute.run(Q.orderBy(inequality, (r) => [Q.asc(r.l)])),
          [
            { l: 2, r: 3 },
            { l: 4, r: null },
            { l: null, r: 1 },
          ],
        );
      }),
    ),
  );
});

test("DISTINCT and set operators compare named storage tuples and respect query boundaries", async () => {
  const nullableInt = Scalar.nullable(Scalar.int4);
  const left = Q.values({ id: nullableInt, tag: Scalar.text }, [
    { id: null, tag: "x" },
    { id: null, tag: "x" },
    { id: 2, tag: "x" },
    { id: 2, tag: "y" },
  ]);
  const right = Q.values({ tag: Scalar.text, id: nullableInt }, [
    { id: null, tag: "x" },
    { id: 3, tag: "z" },
    { id: 3, tag: "z" },
  ]);
  const upper = Q.take(
    Q.orderBy(right, (r) => [Q.desc(r.tag)]),
    Q.literal(Scalar.int4, 1),
  );
  const overlap = Q.intersect(left, right);
  const leftOnly = Q.except(left, right);
  const rows = Q.union(left, upper);
  const x = { id: null, tag: "x" };
  const alsoLeft = [
    { id: 2, tag: "x" },
    { id: 2, tag: "y" },
  ];
  const z = { id: 3, tag: "z" };
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, { database: "postgres", target });
        for (const [query, expected] of [
          [overlap, [x]],
          [leftOnly, alsoLeft],
          [rows, [...alsoLeft, z, x]],
          [Q.except(rows, overlap), [...alsoLeft, z]],
          [Q.intersect(Q.union(leftOnly, upper), right), [z]],
        ] as const) {
          assert.deepEqual(
            yield* compute.run(
              Q.orderBy(query, (r) => [Q.asc(r.id), Q.asc(r.tag)]),
            ),
            expected,
          );
        }
        // A hidden sort field cannot participate in DISTINCT or bind a missing slot.
        const sorted = Q.orderBy(left, (r) => [
          Q.asc(Q.add(r.id, Q.param("offset", Scalar.int4))),
        ]);
        const tags = Q.distinct(Q.select(sorted, (r) => ({ tag: r.tag })));
        assert.deepEqual(
          yield* compute.run(
            Q.orderBy(tags, (r) => [Q.asc(r.tag)]),
            { offset: 3 },
          ),
          [{ tag: "x" }, { tag: "y" }],
        );
        const projectedAfter = Q.select(Q.distinct(left), (r) => ({
          tag: r.tag,
        }));
        assert.equal((yield* compute.run(projectedAfter)).length, 3);
        const amounts = (n: string) => Q.values({ n: Scalar.numeric }, [{ n }]);
        assert.equal(
          (yield* compute.run(Q.union(amounts("1.0"), amounts("1.00")))).length,
          1,
        );
        const unit = Q.values({}, [{}, {}]);
        const empty = Q.values({}, []);
        for (const q of [
          Q.distinct(unit),
          Q.union(empty, unit),
          Q.intersect(unit, unit),
          Q.except(unit, empty),
        ]) {
          assert.deepEqual(yield* compute.run(q), [{}]);
        }
        assert.deepEqual(yield* compute.run(Q.distinct(empty)), []);
        assert.deepEqual(yield* compute.run(Q.except(unit, unit)), []);
        const logical = Q.relation("StoredIds", { id: Scalar.int4 });
        const optional = Q.values({ id: Scalar.nullable(Scalar.int4) }, [
          { id: null },
        ]);
        const combined = Q.union(Q.from(logical), optional);
        const provided = Q.provide(combined, Q.bind(logical, ids(7, 7)));
        assert.deepEqual(
          yield* compute.run(Q.orderBy(provided, (r) => [Q.asc(r.id)])),
          [{ id: 7 }, { id: null }],
        );
      }),
    ),
  );
});

test("set plans validate shape, representation, codecs, parameters and capabilities", () => {
  const left = ids(1);
  const constrained = Scalar.make(
    "int4",
    Schema.Int.check(Schema.isGreaterThan(0)),
    "int4",
  );
  const queries = [
    // @ts-expect-error field names differ
    Q.union(left, Q.values({ x: Scalar.int4 }, [])),
    // @ts-expect-error unexpected extra field
    Q.except(left, Q.values({ id: Scalar.int4, x: Scalar.text }, [])),
    // @ts-expect-error storage types differ
    Q.intersect(left, Q.values({ id: Scalar.text }, [])),
    Q.union(Q.values({ id: constrained }, []), left),
  ];
  for (const q of queries) {
    const planned = compile(q.node, target);
    assert.equal(planned._tag, "Failure");
    assert.equal(planned.failure.reason, "InvalidSetOperation");
  }
  const parameterized = () =>
    Q.select(left, () => ({ id: Q.param("id", Scalar.int4) }));
  const conflict = compile(
    Q.union(parameterized(), parameterized()).node,
    target,
  );
  assert.equal(conflict._tag, "Failure");
  assert.equal(conflict.failure.reason, "ParameterConflict");
  for (const q of [
    Q.distinct(left),
    Q.union(left, left),
    Q.except(left, left),
    Q.intersect(left, left),
    Q.leftJoin(
      left,
      left,
      (a, b) => Q.eq(a.id, b.id),
      (a) => a,
    ),
  ]) {
    const result = compile(q.node, {
      ...target,
      capabilities: ["values", "join"],
    });
    assert.equal(result._tag, "Failure");
    assert.equal(result.failure.reason, "UnsupportedFeature");
  }
});
