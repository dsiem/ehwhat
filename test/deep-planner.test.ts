import assert from "node:assert/strict";
import { test } from "node:test";
import {
  compile,
  duckdbCapabilities,
  postgresCapabilities,
  sparkCapabilities,
  type SqlTarget,
} from "../src/planner.js";
import * as Q from "../src/query.js";
import * as Scalar from "../src/scalar.js";

const targets = [
  { dialect: "postgres", capabilities: postgresCapabilities },
  { dialect: "spark", capabilities: sparkCapabilities },
  { dialect: "duckdb", capabilities: duckdbCapabilities },
] as const;
const base = Q.values(
  { a: Scalar.int4, b: Scalar.int4 },
  [
    { a: 1, b: 4 },
    { a: 2, b: 4 },
  ],
  [["a"]],
);
const swap = (input: typeof base) =>
  Q.select(input, (row) => ({ a: row.b, b: row.a }));
function plan(input: Q.Statement, target: SqlTarget) {
  const result = compile(input.node, target);
  if (result._tag === "Failure") throw result.failure;
  return result.success;
}

for (const backend of targets) {
  test(`${backend.dialect} composes 3,000 projections with intermediate sharing`, () => {
    const target = {
      ...backend,
      id: backend.dialect,
      access: "read-only",
      domains: [],
    } as const;
    let input = base;
    for (let i = 0; i < 2_999; i++) input = swap(input);
    const join = (input: typeof base) =>
      Q.innerJoin(
        swap(input),
        input,
        (left, right) => Q.eq(left.a, right.b),
        (left) => left,
      );
    const deep = plan(join(input), target);
    const shallow = plan(join(swap(base)), target);
    assert.equal(deep.sql, shallow.sql);
    assert.deepEqual(deep.arguments, shallow.arguments);
    assert.deepEqual(deep.explanation.keys, [["a"]]);
    assert.deepEqual(
      deep.explanation.definitions.map(({ uses }) => uses),
      [
        [
          ["Join", "left", "Select", "Select"],
          ["Join", "right", "Select"],
        ],
      ],
    );
    assert.deepEqual(deep.explanation.features.at(-1)?.path, [
      "Join",
      "left",
      ...Array<string>(3_000).fill("Select"),
      "Values",
    ]);
  });
}

test("groups, joins and intersections preserve a key across a deep query", () => {
  const fixture = Q.values(
    { a: Scalar.int4, b: Scalar.int8 },
    [
      { a: 1, b: 4n },
      { a: 2, b: 4n },
    ],
    [["a"]],
  );
  let query = fixture;
  for (let i = 0; i < 1_000; i++) {
    query = Q.groupCount(query, (row) => ({ a: row.a }), "b");
  }
  for (let i = 0; i < 500; i++) {
    query = Q.intersect(
      fixture,
      Q.innerJoin(
        query,
        fixture,
        (l, r) => Q.eq(l.a, r.a),
        (l) => l,
      ),
    );
  }
  const ordered = Q.orderBy(query, (row) => [Q.asc(row.a)]);
  const result = plan(ordered, {
    id: "facts",
    access: "read-only",
    domains: [],
    capabilities: postgresCapabilities,
  });
  assert.equal(result.explanation.ordering, "total");
  assert.deepEqual(result.explanation.keys, [["a"]]);
  assert.deepEqual(
    result.explanation.definitions.map(({ uses }) => uses.length),
    [1_001],
  );
  assert.equal(result.arguments.length, 4);
  assert.equal(result.sql.match(/ GROUP BY /g)?.length, 1_000);
  assert.equal(result.sql.match(/ INTERSECT /g)?.length, 500);
  assert.equal(result.sql.match(/ JOIN /g)?.length, 500);
});
