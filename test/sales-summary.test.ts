import assert from "node:assert/strict";
import { test } from "node:test";
import { Compute, Provider, Q, Scalar, postgresCapabilities } from "ehwhat";
import { Effect } from "effect";
import { makeDatabase } from "./database.js";

test("a prepared sales summary composes filters, calculated measures, and a second aggregation", async () => {
  const Sales = Q.relation("Sales", {
    store: Scalar.text,
    units: Scalar.int4,
    cents: Scalar.int8,
  });
  const upper = Q.param("maxUnits", Scalar.int4);
  const perUnit = Q.param("factor", Scalar.int4);
  const included = Q.where(Q.from(Sales), (s) =>
    Q.and(
      Q.not(Q.like(s.store, Q.param("excluded", Scalar.text))),
      Q.between(s.units, Q.literal(Scalar.int4, 1), upper),
    ),
  );
  const totals = Q.aggregate(
    included,
    (s) => ({ store: s.store }),
    ({ key, rows }) => ({
      store: key.store,
      total: rows.sum((s) => Q.multiply(s.cents, perUnit)),
      spread: Q.subtract(
        rows.max((s) => s.units),
        rows.min((s) => s.units),
      ),
      mean: rows.avg((s) => s.units),
    }),
  );
  const qualifying = Q.where(totals, (t) =>
    Q.gt(t.total, Q.param("minimum", Scalar.numeric)),
  );
  const sales = Q.values(Sales.fields, [
    { store: "west", units: 1, cents: 9_007_199_254_740_993n },
    { store: "west", units: 2, cents: 3n },
    { store: "east", units: 2, cents: 5n },
    { store: "test-shop", units: 1, cents: 10n },
    { store: "west", units: 4, cents: 100n },
  ]);
  const query = Q.provide(qualifying, Provider.bind(Sales, sales));
  const summary = Q.aggregate(
    query,
    () => ({}),
    ({ rows }) => ({
      stores: rows.count(),
      totalWithFee: Q.add(
        rows.sum((s) => s.total),
        Q.literal(Scalar.numeric, "0.05"),
      ),
    }),
  );
  const parameters = {
    excluded: "test%",
    maxUnits: 2,
    factor: 2,
    minimum: "10",
  };
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, {
          database: "postgres",
          target: {
            id: "sales",
            access: "read-only",
            domains: [],
            capabilities: postgresCapabilities,
          },
        });
        assert.deepEqual(yield* compute.run(query, parameters), [
          {
            store: "west",
            total: "18014398509481992",
            spread: 1,
            mean: "1.5000000000000000",
          },
        ]);
        const prepared = yield* compute.prepare(yield* compute.plan(summary));
        assert.deepEqual(yield* prepared.execute(parameters), [
          { stores: 1n, totalWithFee: "18014398509481992.05" },
        ]);
        assert.deepEqual(
          yield* prepared.execute({
            ...parameters,
            minimum: "18014398509481992",
          }),
          [{ stores: 0n, totalWithFee: null }],
        );
      }),
    ),
  );
});
