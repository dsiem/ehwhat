import assert from "node:assert/strict";
import { test } from "node:test";
import { PGlite } from "@electric-sql/pglite";
import {
  compile,
  postgresCapabilities,
  type PostgresTarget,
} from "../src/planner.js";
import * as Q from "../src/query.js";
import * as Scalar from "../src/scalar.js";

const target: PostgresTarget = {
  id: "test",
  access: "read-only",
  domains: [
    { domain: "commerce", database: "postgres" },
    { domain: "customers", database: "postgres" },
  ],
  capabilities: postgresCapabilities,
};

function success(query: Q.Statement) {
  const outcome = compile(query.node, target);
  if (outcome._tag === "Failure") throw outcome.failure;
  return outcome.success;
}

function failure(query: Q.Statement, compute = target, singleDomain = false) {
  const outcome = compile(query.node, compute, { singleDomain });
  assert.equal(outcome._tag, "Failure");
  return outcome.failure;
}

const fields = { id: Scalar.int4 };
const ids = Q.values(fields, [{ id: 1 }, { id: 2 }], [["id"]]);

test("binding uses relation identity and reports the reachable implementation", () => {
  const users = Q.relation("Users", fields, [["id"]]);
  const unrelatedId = Symbol("UnrelatedUsers");
  const unrelatedUsers = Q.relation("Users", fields, [], unrelatedId);
  const unused = Q.param("unused", Scalar.int4);
  const scope = Q.Provider.merge(
    Q.Provider.bind(
      unrelatedUsers,
      Q.where(ids, ({ id }) => Q.eq(id, unused)),
    ),
    Q.Provider.bind(users, ids),
  );
  const query = Q.provide(Q.from(users), scope);

  const plan = success(query);
  assert.deepEqual(plan.explanation.keys, [["id"]]);
  assert.deepEqual(plan.explanation.bindings, [
    { relation: "Users", path: ["Provide", "From", "Users"] },
  ]);
  assert.deepEqual(plan.fixtureKeys[0]?.rows, [[0], [1]]);
  assert.deepEqual(plan.explanation.parameters, []);

  const missing = failure(Q.from(users));
  assert.equal(missing.reason, "UnresolvedRelation");
  assert.deepEqual(missing.path, ["From", "Users"]);
  assert.equal(
    failure(
      Q.provide(
        Q.from(unrelatedUsers),
        Q.Provider.bind(unrelatedUsers, Q.from(unrelatedUsers)),
      ),
    ).reason,
    "CyclicBinding",
  );
});

test("a hidden sibling binding explains how to supply the dependency", () => {
  const Orders = Q.relation("Orders", fields);
  const OrderRecords = Q.relation("OrderRecords", fields);
  const report = Q.from(Orders);
  const policy = Q.Provider.bind(Orders, Q.from(OrderRecords));
  const records = Q.Provider.bind(OrderRecords, ids);

  for (const siblings of [
    Q.Provider.merge(policy, records),
    Q.Provider.merge(records, policy),
  ]) {
    const error = failure(Q.provide(report, siblings));
    assert.equal(error.reason, "UnresolvedRelation");
    assert.deepEqual(error.path, [
      "Provide",
      "From",
      "Orders",
      "From",
      "OrderRecords",
    ]);
    assert.match(error.message, /same provider/);
    assert.match(error.message, /Orders first.*OrderRecords.*result/);
  }

  const ready = Q.provide(Q.provide(report, policy), records);
  assert.deepEqual(
    success(ready).explanation.bindings.map((b) => b.relation),
    ["Orders", "OrderRecords"],
  );
  const otherId = Symbol("Other records");
  const otherRecords = Q.relation("OrderRecords", fields, [], otherId);
  const unrelated = Q.Provider.merge(
    policy,
    Q.Provider.bind(otherRecords, ids),
  );
  assert.equal(
    failure(Q.provide(report, unrelated)).message,
    "No implementation for logical relation OrderRecords",
  );

  const outerRows = Q.values(fields, [{ id: 8 }]);
  const shadowed = Q.provide(
    Q.provide(report, Q.Provider.merge(policy, records)),
    Q.Provider.bind(OrderRecords, outerRows),
  );
  assert.deepEqual(
    success(shadowed).arguments.map(
      (arg) => arg._tag === "Literal" && arg.value,
    ),
    [8],
  );
});

test("composed providers keep dependencies private and allow outer bindings", async () => {
  const view = Q.relation("View", fields);
  const records = Q.relation("Records", fields);
  const source = Q.relation("Source", fields);
  const policy = Q.bind(view, Q.from(records));
  const privateRecords = Q.bind(records, Q.from(source));
  const composed = Q.Provider.provide(policy, privateRecords);

  assert.equal(
    failure(Q.provide(Q.from(records), composed)).reason,
    "UnresolvedRelation",
  );
  const pair = Q.innerJoin(
    Q.from(view),
    Q.from(records),
    () => Q.literal(Scalar.bool, true),
    (v, r) => ({ privateId: v.id, publicId: r.id }),
  );
  const query = Q.provide(
    Q.provide(pair, composed),
    Q.merge(
      Q.bind(source, Q.values(fields, [{ id: 1 }])),
      Q.bind(records, Q.values(fields, [{ id: 2 }])),
    ),
  );
  const plan = success(query);
  const db = await PGlite.create();
  try {
    const args = plan.arguments.map((arg) => {
      assert.equal(arg._tag, "Literal");
      return arg.value;
    });
    assert.deepEqual((await db.query(plan.sql, args)).rows, [
      { privateId: 1, publicId: 2 },
    ]);
  } finally {
    await db.close();
  }
});

test("rejects two declarations sharing the same inference identity", () => {
  const first = Q.relation("Users", fields);
  const second = Q.relation("Users", fields);
  const merged = Q.Provider.merge(
    Q.Provider.bind(first, ids),
    Q.Provider.bind(second, ids),
  );
  const error = failure(Q.provide(Q.from(first), merged));
  assert.equal(error.reason, "AmbiguousRelation");
  assert.match(error.message, /unique-symbol identities/);

  const wrongDeclaration = Q.Provider.bind(second, ids);
  assert.equal(
    failure(Q.provide(Q.from(first), wrongDeclaration)).reason,
    "AmbiguousRelation",
  );
});

test("rejects replacement of a declared key with a bag lacking key evidence", () => {
  const users = Q.relation("Users", fields, [["id"]]);
  const duplicates = Q.values(fields, [{ id: 1 }, { id: 1 }]);
  assert.equal(
    failure(Q.provide(Q.from(users), Q.Provider.bind(users, duplicates)))
      .reason,
    "MissingKeyEvidence",
  );
  const singleton = Q.take(duplicates, Q.literal(Scalar.int4, 1));
  assert.equal(
    success(Q.provide(Q.from(users), Q.Provider.bind(users, singleton)))
      .explanation.cardinality,
    "at-most-one",
  );
});

test("rejects escaped binder identities and same-name parameter declarations", () => {
  let leaked = Q.literal(Scalar.int4, 0);
  const first = Q.select(ids, (row) => {
    leaked = row.id;
    return { id: row.id };
  });
  assert.equal(
    failure(Q.where(first, (row) => Q.eq(row.id, leaked))).reason,
    "ScopeEscape",
  );

  const id = Q.param("id", Scalar.int4);
  const matching = Q.where(ids, (row) => Q.eq(row.id, id));
  const limit = Q.param("id", Scalar.int4);
  assert.equal(failure(Q.take(matching, limit)).reason, "ParameterConflict");
  const shared = success(Q.take(matching, id));
  const params = shared.arguments.filter((arg) => arg._tag === "Param");
  assert.equal(params.length, 1);
  assert.equal(params[0]?.nonnegative, true);
});

test("reports the exact binding and operator requiring a missing capability", () => {
  const users = Q.relation("Users", fields);
  const bound = Q.provide(Q.from(users), Q.Provider.bind(users, ids));
  const error = failure(bound, { ...target, capabilities: [] });
  assert.equal(error.reason, "UnsupportedFeature");
  assert.deepEqual(error.path, ["Provide", "From", "Users", "Values"]);
});

test("rejects read-only writes and reads restricted to one domain", () => {
  const commerce = Q.source("commerce", ["public", "commerce"], fields);
  const customers = Q.source("customers", ["public", "customers"], fields);
  const join = Q.innerJoin(
    Q.table(commerce),
    Q.table(customers),
    (left, right) => Q.eq(left.id, right.id),
    (left) => ({ id: left.id }),
  );
  assert.equal(failure(join, target, true).reason, "MultipleSourceDomains");
  // @ts-expect-error Exercise a JavaScript caller upgrading from the old API.
  const legacy = compile(join.node, target, { atomic: true });
  assert.equal(legacy._tag, "Failure");
  assert.equal(legacy.failure.reason, "InvalidPlanOptions");
  assert.equal(failure(Q.insertInto(commerce, ids)).reason, "ReadOnlyTarget");
  assert.equal(
    failure(join, { ...target, domains: [] }).reason,
    "IncompatibleSource",
  );
});

test("preserves sort and limit semantics through later projection and filtering", async () => {
  const db = await PGlite.create();
  try {
    await db.exec(`
      CREATE SCHEMA other;
      CREATE DOMAIN other.int4 AS pg_catalog.int4 CHECK (VALUE < 0);
      CREATE DOMAIN other.bool AS pg_catalog.bool CHECK (VALUE);
      SET search_path TO other, pg_catalog;
    `);
    const source = Q.values(
      fields,
      [1, 3, 5, 2, 4].map((id) => ({ id })),
      [["id"]],
    );
    const sorted = Q.orderBy(source, ({ id }) => [Q.desc(id)]);
    const topThree = Q.take(sorted, Q.literal(Scalar.int4, 3));
    const selected = Q.select(topThree, (row) => ({ position: row.id }));
    const filtered = Q.where(selected, ({ position }) =>
      Q.eq(
        Q.eq(position, Q.literal(Scalar.int4, 4)),
        Q.literal(Scalar.bool, false),
      ),
    );
    const plan = success(filtered);
    assert.equal(plan.explanation.ordering, "total");
    const values = plan.arguments.map((arg) =>
      arg._tag === "Literal" ? arg.value : undefined,
    );
    const result = await db.query(plan.sql, values);
    assert.deepEqual(result.rows, [{ position: 5 }, { position: 3 }]);

    const reordered = Q.orderBy(topThree, ({ id }) => [Q.asc(id)]);
    const secondPlan = success(Q.take(reordered, Q.literal(Scalar.int4, 2)));
    const secondValues = secondPlan.arguments.map((arg) =>
      arg._tag === "Literal" ? arg.value : undefined,
    );
    assert.deepEqual((await db.query(secondPlan.sql, secondValues)).rows, [
      { id: 3 },
      { id: 4 },
    ]);
  } finally {
    await db.close();
  }
});

test("folds a read into one SELECT and carries a hidden numeric sort across a limit", async () => {
  const rows = Q.values({ score: Scalar.int8, name: Scalar.text }, [
    { score: 2n, name: "drop" },
    { score: 10n, name: "z" },
    { score: 11n, name: "a" },
    { score: 12n, name: "last" },
  ]);
  const byName = Q.orderBy(rows, (row) => [Q.asc(row.name)]);
  const byScore = Q.orderBy(byName, (row) => [Q.asc(row.score)]);
  const top = Q.take(byScore, Q.literal(Scalar.int4, 3));
  const renamed = Q.select(top, (row) => ({ score: row.name }));
  const filtered = Q.where(renamed, (row) =>
    Q.eq(
      Q.eq(row.score, Q.literal(Scalar.text, "drop")),
      Q.literal(Scalar.bool, false),
    ),
  );
  const db = await PGlite.create();
  try {
    await db.exec(`
      CREATE SCHEMA other;
      CREATE DOMAIN other.int8 AS pg_catalog.int8 CHECK (VALUE < 0);
      SET search_path TO other, pg_catalog;
    `);
    const execute = async (query: Q.Statement, selects: number) => {
      const { sql, arguments: args } = success(query);
      assert.equal(sql.match(/\bSELECT\b/g)?.length, selects, sql);
      return (
        await db.query(
          sql,
          args.map((arg) => {
            assert.equal(arg._tag, "Literal");
            return arg.value;
          }),
        )
      ).rows;
    };
    assert.deepEqual(await execute(top, 1), [
      { score: "2", name: "drop" },
      { score: "10", name: "z" },
      { score: "11", name: "a" },
    ]);
    assert.deepEqual(await execute(filtered, 2), [
      { score: "z" },
      { score: "a" },
    ]);
  } finally {
    await db.close();
  }
});

test("distinguishes ordering on tied values from a total order", () => {
  const rows = Q.values(
    { id: Scalar.int4, score: Scalar.int4 },
    [
      { id: 1, score: 2 },
      { id: 2, score: 2 },
    ],
    [["id"]],
  );
  const tied = success(Q.orderBy(rows, ({ score }) => [Q.desc(score)]));
  assert.equal(tied.explanation.ordering, "partial");
  const brokenTies = success(
    Q.orderBy(rows, ({ id, score }) => [Q.desc(score), Q.asc(id)]),
  );
  assert.equal(brokenTies.explanation.ordering, "total");
});

test("uses PostgreSQL null and empty-input grouping semantics", async () => {
  const shape = { team: Scalar.nullable(Scalar.text) };
  const memberships = Q.values(shape, [
    { team: null },
    { team: "ops" },
    { team: null },
  ]);
  const grouped = Q.groupCount(memberships, ({ team }) => ({ team }), "count");
  const groupedPlan = success(Q.orderBy(grouped, ({ team }) => [Q.asc(team)]));
  const global = Q.groupCount(Q.values(shape, []), () => ({}), "count");
  const globalPlan = success(global);
  assert.equal(groupedPlan.explanation.ordering, "total");
  assert.equal(globalPlan.explanation.cardinality, "exactly-one");

  const db = await PGlite.create();
  try {
    assert.deepEqual(
      (await db.query(groupedPlan.sql, [null, "ops", null])).rows,
      [
        { team: "ops", count: "1" },
        { team: null, count: "2" },
      ],
    );
    assert.deepEqual((await db.query(globalPlan.sql)).rows, [{ count: "0" }]);
    const pairs = success(
      Q.where(grouped, ({ count }) => Q.eq(count, Q.literal(Scalar.int8, 2n))),
    );
    assert.match(pairs.sql, / HAVING /);
    assert.equal(pairs.sql.match(/\bSELECT\b/g)?.length, 1, pairs.sql);
    assert.deepEqual(
      (await db.query(pairs.sql, [null, "ops", null, "2"])).rows,
      [{ team: null, count: "2" }],
    );
    const none = success(
      Q.where(global, ({ count }) => Q.eq(count, Q.literal(Scalar.int8, 1n))),
    );
    assert.deepEqual((await db.query(none.sql, ["1"])).rows, []);
  } finally {
    await db.close();
  }
});

test("inserts through quoted identifiers and allows suppressed RETURNING rows", async () => {
  const shape = { id: Scalar.int4, name: Scalar.text };
  const table = Q.source("commerce", ["public", 'write"table'], shape, [
    ["id"],
  ]);
  const writable: PostgresTarget = { ...target, access: "read-write" };
  const insert = (id: number, name: string) =>
    Q.insertInto(table, Q.values(shape, [{ id, name }]), ({ id, name }) => ({
      id,
      name,
    }));
  const db = await PGlite.create();
  try {
    await db.exec(`
      CREATE TABLE public."write""table" (id int4 PRIMARY KEY, name text NOT NULL);
      CREATE FUNCTION skip_writes() RETURNS trigger LANGUAGE plpgsql
      AS $$ BEGIN RETURN NULL; END $$;
      CREATE TRIGGER skip_write BEFORE INSERT ON public."write""table"
        FOR EACH ROW WHEN (NEW.id = 2) EXECUTE FUNCTION skip_writes();
    `);

    const name = "O'Reilly";
    const outcome = compile(insert(1, name).node, writable);
    assert.equal(outcome._tag, "Success");
    const plan = outcome.success;
    assert.equal(plan.explanation.cardinality, "at-most-one");
    assert.deepEqual(plan.explanation.keys, [["id"]]);
    assert.deepEqual((await db.query(plan.sql, [1, name])).rows, [
      { id: 1, name },
    ]);

    const suppressed = compile(insert(2, name).node, writable);
    assert.equal(suppressed._tag, "Success");
    assert.deepEqual(
      (await db.query(suppressed.success.sql, [2, name])).rows,
      [],
    );
  } finally {
    await db.close();
  }
});

test("rejects nullable or empty logical key declarations", () => {
  const nullable = { id: Scalar.nullable(Scalar.int4) };
  const users = Q.relation("Users", nullable, [["id"]]);
  const user = Q.values(nullable, [{ id: null }]);
  assert.equal(
    failure(Q.provide(Q.from(users), Q.Provider.bind(users, user))).reason,
    "MissingKeyEvidence",
  );

  const noKey = Q.relation("EmptyKey", fields, [[]]);
  assert.equal(
    failure(Q.provide(Q.from(noKey), Q.Provider.bind(noKey, ids))).reason,
    "MissingKeyEvidence",
  );
});
