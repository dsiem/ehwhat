import assert from "node:assert/strict";
import { Effect } from "effect";
import { type Compute, Provider, Q, Scalar } from "ehwhat";

const numbers = Q.relation("Numbers", { 0: Scalar.int4 }, [["0"]]);
const source = Q.union(
  Q.values({ 0: Scalar.int4 }, [{ 0: 1 }, { 0: 2 }]),
  Q.values({ "0": Scalar.int4 }, [{ "0": 2 }, { "0": 3 }]),
);
const minimum = Q.param("minimum", Scalar.int4);

function countExcept(excluded: readonly number[]) {
  const visible = Q.where(Q.from(numbers), (row) => {
    const matches = excluded.map((n) =>
      Q.eq(row[0], Q.literal(Scalar.int4, n)),
    );
    return Q.and(Q.gte(row[0], minimum), Q.not(Q.or(...matches)));
  });
  return Q.provide(
    Q.groupCount(visible, () => ({}), "count"),
    Provider.bind(numbers, source),
  );
}

export function checkPortableReport<
  T extends string,
  D extends Compute.Dialect,
  E,
>(compute: Compute.QueryOperations<T, D, E>) {
  return Effect.gen(function* () {
    const all = yield* compute.plan(countExcept([]));
    assert.deepEqual(yield* compute.exactlyOne(all, { minimum: 1 }), {
      count: 3n,
    });
    assert.deepEqual(yield* compute.exactlyOne(all, { minimum: 2 }), {
      count: 2n,
    });
    assert.deepEqual(yield* compute.run(countExcept([2]), { minimum: 2 }), [
      { count: 1n },
    ]);
  });
}
