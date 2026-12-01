import assert from "node:assert/strict";
import { test } from "node:test";
import {
  compile,
  postgresCapabilities,
  type PostgresTarget,
} from "../src/planner.js";
import * as Q from "../src/query.js";
import * as Scalar from "../src/scalar.js";

const target: PostgresTarget = {
  id: "keys",
  access: "read-write",
  capabilities: postgresCapabilities,
  domains: [{ domain: "app", database: "db" }],
};
const shape = {
  id: Scalar.int4,
  alternative: Scalar.int4,
  category: Scalar.int4,
};
const table = Q.source("app", ["public", "records"], shape, [
  ["id"],
  ["alternative"],
]);
const records = Q.table(table);

function explain(query: Q.Statement) {
  const result = compile(query.node, target);
  if (result._tag === "Failure") throw result.failure;
  return result.success.explanation;
}

test("every alias of a projected key satisfies logical, join, and ordering requirements", () => {
  const Logical = Q.relation("Required", { needed: Scalar.int4 }, [["needed"]]);
  const projections = [
    Q.select(records, (row) => ({ ignored: row.id, needed: row.id })),
    Q.select(records, (row) => ({ needed: row.id, ignored: row.id })),
  ];
  for (const projected of projections) {
    const bound = Q.provide(Q.from(Logical), Q.bind(Logical, projected));
    assert.deepEqual(explain(bound).keys, [["needed"]]);
    assert.equal(
      explain(Q.orderBy(projected, (row) => [Q.asc(row.needed)])).ordering,
      "total",
    );
    const joined = Q.innerJoin(
      records,
      projected,
      (l, r) => Q.eq(l.id, r.needed),
      (l) => ({ other: l.alternative }),
    );
    assert.deepEqual(explain(joined).keys, [["other"]]);
  }
});

test("hidden sort columns retain an established total ordering after projection and binding", () => {
  const sorted = Q.orderBy(records, (row) => [Q.asc(row.id)]);
  const hidden = Q.select(sorted, (row) => ({ category: row.category }));
  const Logical = Q.relation("Categories", { category: Scalar.int4 });
  const bound = Q.provide(Q.from(Logical), Q.bind(Logical, hidden));
  assert.deepEqual(explain(bound).keys, []);
  assert.equal(explain(bound).ordering, "total");
  assert.equal(
    explain(Q.orderBy(bound, (row) => [Q.asc(row.category)])).ordering,
    "partial",
  );
});

test("ten one-to-one scans expose minimal candidate keys without redundant supersets", () => {
  const base = Q.table(
    Q.source("app", ["public", "ids"], { id: Scalar.int4 }, [["id"]]),
  );
  let chain = base;
  for (let i = 1; i < 10; i++) {
    chain = Q.innerJoin(
      chain,
      base,
      (l, r) => Q.eq(l.id, r.id),
      (l, r) => ({ ...l, ["id" + i]: r.id }),
    );
  }
  assert.deepEqual(explain(chain).keys, [
    ["id"],
    ...Array.from({ length: 9 }, (_, i) => ["id" + (i + 1)]),
  ]);
});

test("many-to-many joins prove requested composite keys independently of their examples", () => {
  const joined = Q.innerJoin(
    records,
    records,
    (l, r) => Q.eq(l.category, r.category),
    (l, r) => ({
      left: l.id,
      leftAlt: l.alternative,
      right: r.id,
      rightAlt: r.alternative,
    }),
  );
  assert.deepEqual(explain(joined).keys, [["left", "right"]]);
  const key = Q.relation(
    "AlternatePair",
    { leftAlt: Scalar.int4, rightAlt: Scalar.int4 },
    [["leftAlt", "rightAlt"]],
  );
  assert.deepEqual(explain(Q.provide(Q.from(key), Q.bind(key, joined))).keys, [
    ["leftAlt", "rightAlt"],
  ]);
  assert.equal(
    explain(Q.orderBy(joined, (r) => [Q.asc(r.leftAlt), Q.asc(r.rightAlt)]))
      .ordering,
    "total",
  );
  assert.equal(
    explain(Q.orderBy(joined, (r) => [Q.asc(r.left), Q.asc(r.leftAlt)]))
      .ordering,
    "partial",
  );
});

test("conjunctive joins can match every column of a composite key", () => {
  const pairs = Q.table(
    Q.source("app", ["public", "pairs"], shape, [["category", "alternative"]]),
  );
  const join = (combine: typeof Q.and) =>
    Q.innerJoin(
      records,
      pairs,
      (l, r) =>
        combine(
          Q.eq(l.category, r.category),
          Q.eq(r.alternative, l.alternative),
        ),
      (l) => ({ id: l.id }),
    );
  assert.deepEqual(explain(join(Q.and)).keys, [["id"]]);
  assert.deepEqual(explain(join(Q.or)).keys, []);
  const singleton = Q.innerJoin(
    records,
    records,
    (l, r) => Q.or(Q.eq(l.id, r.id)),
    (l) => ({ id: l.id }),
  );
  assert.deepEqual(explain(singleton).keys, [["id"]]);
});

test("group and returning projections keep the uniqueness of their input aliases", () => {
  const unkeyed = Q.table(Q.source("app", ["public", "unkeyed"], shape));
  const grouped = Q.groupCount(
    unkeyed,
    (row) => ({ first: row.id, second: row.id }),
    "n",
  );
  assert.equal(
    explain(Q.orderBy(grouped, (row) => [Q.asc(row.second)])).ordering,
    "total",
  );
  const groupedKey = Q.groupCount(
    records,
    (row) => ({ category: row.category, key: row.id }),
    "n",
  );
  assert.deepEqual(explain(groupedKey).keys, [["key"]]);
  const inserted = Q.insertInto(table, records, (row) => ({
    myId: row.id,
    category: row.category,
  }));
  assert.deepEqual(explain(inserted).keys, [["myId"]]);
});

test("reinterpreting a key retains its SQL identity through a provider and sort", () => {
  const retyped = Q.select(records, (row) => ({
    stored: Q.reinterpret(row.id, Scalar.int4),
  }));
  const Logical = Q.relation("RawId", { stored: Scalar.int4 }, [["stored"]]);
  const bound = Q.provide(Q.from(Logical), Q.bind(Logical, retyped));
  assert.deepEqual(explain(bound).keys, [["stored"]]);
  assert.equal(
    explain(
      Q.orderBy(records, (r) => [Q.asc(Q.reinterpret(r.id, Scalar.int4))]),
    ).ordering,
    "total",
  );
});
