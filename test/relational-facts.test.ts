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
  id: "facts",
  access: "read-write",
  capabilities: postgresCapabilities,
  domains: [{ domain: "app", database: "db" }],
};
function explain(query: Q.Statement) {
  const result = compile(query.node, target);
  if (result._tag === "Failure") throw result.failure;
  return result.success.explanation;
}
const shape = { id: Scalar.int4, value: Scalar.nullable(Scalar.text) };
const rows = Q.table(Q.source("app", ["public", "rows"], shape, [["id"]]));
const unkeyed = Q.table(Q.source("app", ["public", "other"], shape));
const zero = Q.values(shape, []);
const one = Q.values(shape, [{ id: 1, value: null }]);

test("distinct and set operations prove null-aware tuple uniqueness through ordering", () => {
  const distinct = Q.distinct(unkeyed);
  assert.deepEqual(explain(distinct).keys, [["id", "value"]]);
  assert.equal(
    explain(Q.orderBy(distinct, (x) => [Q.asc(x.id), Q.asc(x.value)])).ordering,
    "total",
  );
  assert.deepEqual(explain(Q.union(rows, unkeyed)).keys, [["id", "value"]]);
  assert.deepEqual(explain(Q.intersect(unkeyed, rows)).keys, [["id"]]);
  assert.deepEqual(explain(Q.except(rows, unkeyed)).keys, [["id"]]);
});

test("empty inputs and empty tuples have sound bounds", () => {
  assert.equal(explain(Q.union(zero, one)).cardinality, "exactly-one");
  assert.equal(explain(Q.intersect(zero, rows)).cardinality, "zero");
  assert.equal(explain(Q.except(one, zero)).cardinality, "exactly-one");
  assert.equal(explain(Q.except(one, one)).cardinality, "at-most-one");
  const tuples = Q.distinct(Q.values({}, [{}, {}]));
  assert.deepEqual(explain(tuples).keys, []);
  assert.equal(explain(tuples).cardinality, "at-most-one");
});

test("outer joins retain only sound projected keys", () => {
  const left = Q.leftJoin(
    rows,
    rows,
    (l, r) => Q.eq(l.id, r.id),
    (l, r) => ({ l: l.id, r: r.id }),
  );
  const right = Q.rightJoin(
    rows,
    rows,
    (l, r) => Q.eq(l.id, r.id),
    (l, r) => ({ l: l.id, r: r.id }),
  );
  const full = Q.fullJoin(
    rows,
    rows,
    (l, r) => Q.eq(l.id, r.id),
    (l, r) => ({ l: l.id, r: r.id }),
  );
  assert.deepEqual(explain(left).keys, [["l"]]);
  assert.deepEqual(explain(right).keys, [["r"]]);
  assert.deepEqual(explain(full).keys, []);
  assert.equal(explain(Q.orderBy(left, (x) => [Q.asc(x.l)])).ordering, "total");
  assert.equal(
    explain(Q.orderBy(full, (x) => [Q.asc(x.l)])).ordering,
    "partial",
  );
});

test("outer join cardinality accounts for preserved rows", () => {
  const left = Q.leftJoin(
    one,
    zero,
    (l, r) => Q.eq(l.id, r.id),
    (l) => ({ id: l.id }),
  );
  const full = Q.fullJoin(
    one,
    one,
    (l, r) => Q.eq(l.id, r.id),
    (l) => ({ id: l.id }),
  );
  const empty = Q.fullJoin(
    zero,
    one,
    (l, r) => Q.eq(l.id, r.id),
    (_, r) => ({ id: r.id }),
  );
  assert.equal(explain(left).cardinality, "exactly-one");
  assert.equal(explain(full).cardinality, "unbounded");
  assert.equal(explain(empty).cardinality, "exactly-one");
});
