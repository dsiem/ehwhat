import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect, Schema, SchemaTransformation } from "effect";
import * as Compute from "../src/compute.js";
import type { RelNode } from "../src/ir.js";
import {
  compile,
  postgresCapabilities,
  type PostgresTarget,
} from "../src/planner.js";
import * as Q from "../src/query.js";
import * as Scalar from "../src/scalar.js";
import { makeDatabase } from "./database.js";

const target: PostgresTarget = {
  id: "operators",
  access: "read-only",
  domains: [],
  capabilities: postgresCapabilities,
};
const setup = Effect.gen(function* () {
  const { sql } = yield* makeDatabase;
  return { sql, compute: Compute.make(sql, { database: "postgres", target }) };
});
const one = Q.literal(Scalar.int4, 1);
const truth = Q.literal(Scalar.bool, true);
const nullInt = Q.literal(Scalar.nullable(Scalar.int4), null);
const seed = Q.values({ n: Scalar.int4 }, [{ n: 1 }]);
function planned(query: Q.Statement) {
  const result = compile(query.node, target);
  if (result._tag === "Failure") throw result.failure;
  return result.success;
}
function invalid(node: RelNode, reason = "InvalidExpression") {
  const result = compile(node, target);
  assert.equal(result._tag, "Failure");
  if (result._tag === "Failure") assert.equal(result.failure.reason, reason);
}

test("deeply composed predicates keep their parameter and three-valued operations", () => {
  const flag = Q.param("flag", Scalar.nullable(Scalar.bool));
  let condition = Q.not(flag);
  for (let depth = 1; depth < 3_000; depth++) condition = Q.not(condition);
  const plan = planned(Q.where(seed, () => condition));
  assert.equal(plan.sql.match(/\(NOT /g)?.length, 3_000);
  assert.deepEqual(
    plan.explanation.parameters.map((p) => p.name),
    ["flag"],
  );
});

test("boolean operators preserve PostgreSQL three-valued logic", async () => {
  const values = [true, false, null];
  const rows = values.flatMap((a) => values.map((b) => ({ a, b })));
  const query = Q.select(
    Q.values(
      {
        a: Scalar.nullable(Scalar.bool),
        b: Scalar.nullable(Scalar.bool),
      },
      rows,
    ),
    (row) => ({
      a: row.a,
      b: row.b,
      all: Q.and(),
      any: Q.or(),
      singleAnd: Q.and(row.a),
      singleOr: Q.or(row.a),
      and: Q.and(row.a, row.b, truth),
      or: Q.or(row.a, row.b, Q.literal(Scalar.bool, false)),
      not: Q.not(row.a),
    }),
  );
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        assert.deepEqual(
          yield* compute.run(query),
          rows.map(({ a, b }) => ({
            a,
            b,
            all: true,
            any: false,
            singleAnd: a,
            singleOr: a,
            and:
              a === false || b === false
                ? false
                : a === null || b === null
                  ? null
                  : true,
            or:
              a === true || b === true
                ? true
                : a === null || b === null
                  ? null
                  : false,
            not: a === null ? null : !a,
          })),
        );
        const filtered = Q.where(query, (r) =>
          Q.and(Q.not(Q.isNull(r.a)), r.or),
        );
        assert.equal((yield* compute.run(filtered)).length, 4);
      }),
    ),
  );
});

test("comparisons and inclusive ranges retain NULL semantics", async () => {
  const query = Q.select(
    Q.values({ n: Scalar.nullable(Scalar.int4) }, [
      { n: null },
      { n: 1 },
      { n: 2 },
      { n: 3 },
    ]),
    ({ n }) => ({
      ne: Q.ne(n, 2),
      lt: Q.lt(n, 2),
      lte: Q.lte(n, 2),
      gt: Q.gt(n, 2),
      gte: Q.gte(n, 2),
      between: Q.between(n, one, 2),
      nullBound: Q.between(n, 2, null),
    }),
  );
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        assert.deepEqual(yield* compute.run(query), [
          {
            ne: null,
            lt: null,
            lte: null,
            gt: null,
            gte: null,
            between: null,
            nullBound: null,
          },
          {
            ne: true,
            lt: true,
            lte: true,
            gt: false,
            gte: false,
            between: true,
            nullBound: false,
          },
          {
            ne: false,
            lt: false,
            lte: true,
            gt: false,
            gte: true,
            between: true,
            nullBound: null,
          },
          {
            ne: true,
            lt: false,
            lte: false,
            gt: true,
            gte: true,
            between: false,
            nullBound: null,
          },
        ]);
      }),
    ),
  );
});

test("IN handles empty lists, mixed NULL candidates, and retained input codecs", async () => {
  const query = Q.select(
    Q.values({ n: Scalar.nullable(Scalar.int4) }, [
      { n: null },
      { n: 1 },
      { n: 2 },
    ]),
    ({ n }) => ({
      empty: Q.inList(n, []),
      missing: Q.inList(n, [1]),
      mixed: Q.inList(n, [1, nullInt]),
      allNull: Q.inList(n, [nullInt]),
      retained: Q.inList(Q.param("probe", Scalar.nullable(Scalar.int4)), []),
    }),
  );
  const custom = Scalar.make(
    "int4",
    Schema.Number.pipe(
      Schema.decodeTo(
        Schema.String,
        SchemaTransformation.transform({
          decode: (n) => String(n),
          encode: (s) => Number(s),
        }),
      ),
    ),
    "int4",
  );
  const encoded = Q.select(seed, () => ({
    empty: Q.inList(Q.param("encoded", custom), []),
    sum: Q.add(Q.param("operand", custom), one),
  }));
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        assert.deepEqual(yield* compute.run(query, { probe: null }), [
          {
            empty: false,
            missing: null,
            mixed: null,
            allNull: null,
            retained: false,
          },
          {
            empty: false,
            missing: true,
            mixed: true,
            allNull: null,
            retained: false,
          },
          {
            empty: false,
            missing: false,
            mixed: null,
            allNull: null,
            retained: false,
          },
        ]);
        const plan = yield* compute.plan(query);
        assert.equal((yield* compute.execute(plan, { probe: 7 })).length, 3);
        const error = yield* Effect.flip(
          // @ts-expect-error Dynamic inputs still pass through the retained descriptor.
          compute.execute(plan, { probe: "invalid" }),
        );
        assert.ok(
          error instanceof Compute.ExecutionError && error.reason === "Input",
        );
        assert.deepEqual(
          yield* compute.run(encoded, { encoded: "4", operand: "2" }),
          [{ empty: false, sum: 3 }],
        );
      }),
    ),
  );
});

test("direct comparison values bind through the expression's codec", async () => {
  const orderCode = Scalar.make(
    "int4",
    Schema.Int.pipe(
      Schema.decodeTo(
        Schema.String,
        SchemaTransformation.transform({
          decode: (n) => `order-${n}`,
          encode: (code) => Number(code.replace(/^order-/, "")),
        }),
      ),
    ),
  );
  const orders = Q.values({ code: orderCode, name: Scalar.text }, [
    { code: "order-1", name: "Ada" },
    { code: "order-2", name: "O'Reilly" },
  ]);
  const query = Q.where(orders, ({ code, name }) =>
    Q.and(Q.eq(code, "order-2"), Q.like(name, "O'Reilly%")),
  );
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const plan = yield* compute.plan(query);
        assert.ok(!plan.sql.includes("Reilly%"));
        assert.deepEqual(yield* compute.execute(plan, {}), [
          { code: "order-2", name: "O'Reilly" },
        ]);
      }),
    ),
  );
});

test("LIKE binds patterns without changing SQL text", async () => {
  const pattern = Q.param("pattern", Scalar.text);
  const query = Q.where(
    Q.values({ name: Scalar.text }, [
      { name: "O'Reilly" },
      { name: "Ada" },
      { name: "A_a" },
    ]),
    ({ name }) => Q.like(name, pattern),
  );
  const plan = planned(query);
  assert.ok(!plan.sql.includes("O'Reilly"));
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const plan = yield* compute.plan(query);
        assert.deepEqual(yield* compute.execute(plan, { pattern: "O'%" }), [
          { name: "O'Reilly" },
        ]);
        assert.deepEqual(yield* compute.execute(plan, { pattern: "A_a" }), [
          { name: "Ada" },
          { name: "A_a" },
        ]);
        assert.deepEqual(
          yield* compute.execute(plan, { pattern: "%' OR TRUE --" }),
          [],
        );
        const nullable = Q.select(seed, () => ({
          value: Q.like(Q.literal(Scalar.nullable(Scalar.text), null), pattern),
        }));
        assert.deepEqual(yield* compute.run(nullable, { pattern: "%" }), [
          { value: null },
        ]);
      }),
    ),
  );
});

test("arithmetic retains numeric precision, promotion, and nullability", async () => {
  const large = 9_007_199_254_740_993n;
  const query = Q.select(
    Q.values(
      {
        small: Scalar.int4,
        big: Scalar.int8,
        nil: Scalar.nullable(Scalar.int4),
      },
      [{ small: -19, big: large, nil: null }],
    ),
    (r) => {
      const four = Q.literal(Scalar.int4, 4);
      const decimal = Q.literal(Scalar.numeric, "2.50");
      return {
        add: Q.add(r.small, four),
        subtract: Q.subtract(r.small, four),
        multiply: Q.multiply(r.small, four),
        divide: Q.divide(r.small, four),
        mod: Q.mod(r.small, four),
        exact: Q.add(r.big, Q.literal(Scalar.int8, 2n)),
        promoted: Q.add(r.small, r.big),
        mixedSubtract: Q.subtract(r.big, four),
        mixedMultiply: Q.multiply(four, r.big),
        mixedDivide: Q.divide(r.big, four),
        mixedMod: Q.mod(r.big, four),
        decimalAdd: Q.add(r.big, decimal),
        decimalSubtract: Q.subtract(decimal, r.small),
        decimalMultiply: Q.multiply(r.big, decimal),
        decimalDivide: Q.divide(r.small, decimal),
        decimalMod: Q.mod(decimal, four),
        nilAdd: Q.add(r.nil, four),
        nilSubtract: Q.subtract(r.nil, four),
        nilMultiply: Q.multiply(r.nil, four),
        nilDivide: Q.divide(r.nil, four),
        nilMod: Q.mod(r.nil, four),
      };
    },
  );
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        assert.deepEqual(yield* compute.run(query), [
          {
            add: -15,
            subtract: -23,
            multiply: -76,
            divide: -4,
            mod: -3,
            exact: large + 2n,
            promoted: large - 19n,
            mixedSubtract: large - 4n,
            mixedMultiply: large * 4n,
            mixedDivide: large / 4n,
            mixedMod: large % 4n,
            decimalAdd: "9007199254740995.50",
            decimalSubtract: "21.50",
            decimalMultiply: "22517998136852482.50",
            decimalDivide: "-7.6000000000000000",
            decimalMod: "2.50",
            nilAdd: null,
            nilSubtract: null,
            nilMultiply: null,
            nilDivide: null,
            nilMod: null,
          },
        ]);
      }),
    ),
  );
});

test("planner rejects dynamic operator type and representation mismatches", () => {
  const customInt = Q.literal(Scalar.make("int4", Schema.Number), 1);
  const customText = Q.literal(Scalar.make("text", Schema.String), "a");
  const customBool = Q.literal(Scalar.make("boolean", Schema.Boolean), true);
  const text = Q.literal(Scalar.text, "a");
  const expressions = [
    // @ts-expect-error JavaScript can supply an integer to AND.
    Q.and(truth, one),
    // @ts-expect-error JavaScript can supply an integer to NOT.
    Q.not(one),
    // @ts-expect-error JavaScript can supply a custom boolean representation.
    Q.or(truth, customBool),
    // @ts-expect-error JavaScript can compare different SQL types.
    Q.ne(one, text),
    // @ts-expect-error JavaScript can compare incompatible representations.
    Q.lt(one, customInt),
    // @ts-expect-error JavaScript can supply an incompatible range bound.
    Q.between(one, one, customInt),
    // @ts-expect-error JavaScript can supply an incompatible list candidate.
    Q.inList(one, [one, text]),
    // @ts-expect-error JavaScript can apply LIKE to custom text representation.
    Q.like(customText, customText),
    // @ts-expect-error JavaScript can perform arithmetic on encoded domains.
    Q.add(customInt, customInt),
    // @ts-expect-error JavaScript can supply a text arithmetic operand.
    Q.divide(one, text),
  ];
  for (const expression of expressions)
    invalid(Q.select(seed, () => ({ value: expression })).node);
});

test("operator scope and output descriptors are checked recursively", () => {
  let captured: Q.Expr<typeof Scalar.int4> | undefined;
  Q.select(seed, ({ n }) => {
    captured = n;
    return { n };
  });
  assert.ok(captured);
  const escaped = captured;
  for (const expression of [
    Q.and(truth, Q.lt(escaped, one)),
    Q.inList(escaped, []),
    Q.between(one, one, escaped),
    Q.add(one, escaped),
  ])
    invalid(Q.select(seed, () => ({ value: expression })).node, "ScopeEscape");
  const query = Q.select(seed, () => ({ value: Q.add(one, one) }));
  invalid({ ...query.node, fields: { value: Scalar.bool } });
  const nullable = Q.select(seed, () => ({ value: Q.add(nullInt, one) }));
  invalid({ ...nullable.node, fields: { value: Scalar.int4 } });
  const raw = Q.select(seed, () => ({ value: Q.and(truth, truth) }));
  assert.equal(raw.node._tag, "Select");
  if (raw.node._tag === "Select") {
    invalid({
      ...raw.node,
      projection: {
        // @ts-expect-error Dynamic IR may violate the closed operator arity.
        value: { _tag: "ScalarCall", operator: "not", args: [] },
      },
    });
  }
});

test("fixed PostgreSQL operators survive a hostile search_path", async () => {
  const query = Q.select(seed, () => ({
    ne: Q.ne(one, Q.literal(Scalar.int4, 2)),
    lt: Q.lt(one, Q.literal(Scalar.int4, 2)),
    lte: Q.lte(one, one),
    gt: Q.gt(Q.literal(Scalar.int4, 2), one),
    gte: Q.gte(one, one),
    between: Q.between(one, one, Q.literal(Scalar.int4, 2)),
    list: Q.inList(one, [one]),
    like: Q.like(Q.literal(Scalar.text, "hello"), Q.literal(Scalar.text, "h%")),
    add: Q.add(one, one),
    subtract: Q.subtract(Q.literal(Scalar.int4, 3), one),
    multiply: Q.multiply(Q.literal(Scalar.int4, 2), one),
    divide: Q.divide(Q.literal(Scalar.int4, 4), Q.literal(Scalar.int4, 2)),
    mod: Q.mod(Q.literal(Scalar.int4, 5), Q.literal(Scalar.int4, 3)),
  }));
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, compute } = yield* setup;
        yield* sql.unsafe("CREATE SCHEMA hostile");
        yield* sql.unsafe(
          "CREATE FUNCTION hostile.bad_bool(int, int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT FALSE'",
        );
        yield* sql.unsafe(
          "CREATE FUNCTION hostile.bad_int(int, int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 999'",
        );
        yield* sql.unsafe(
          "CREATE FUNCTION hostile.bad_text(text, text) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT FALSE'",
        );
        for (const operator of ["=", "<>", "<", "<=", ">", ">="]) {
          yield* sql.unsafe(
            `CREATE OPERATOR hostile.${operator} (LEFTARG = int, RIGHTARG = int, FUNCTION = hostile.bad_bool)`,
          );
        }
        for (const operator of ["+", "-", "*", "/", "%"]) {
          yield* sql.unsafe(
            `CREATE OPERATOR hostile.${operator} (LEFTARG = int, RIGHTARG = int, FUNCTION = hostile.bad_int)`,
          );
        }
        yield* sql.unsafe(
          "CREATE OPERATOR hostile.~~ (LEFTARG = text, RIGHTARG = text, FUNCTION = hostile.bad_text)",
        );
        yield* sql.unsafe("SET search_path TO hostile, pg_catalog");
        assert.deepEqual(yield* sql.unsafe("SELECT 1 + 1 AS value"), [
          { value: 999 },
        ]);
        assert.deepEqual(yield* compute.run(query), [
          {
            ne: true,
            lt: true,
            lte: true,
            gt: true,
            gte: true,
            between: true,
            list: true,
            like: true,
            add: 2,
            subtract: 2,
            multiply: 2,
            divide: 2,
            mod: 2,
          },
        ]);
      }),
    ),
  );
});
