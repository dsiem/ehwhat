import type { Schema } from "effect";
import { Q, Scalar } from "ehwhat";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
type Assert<T extends true> = T;

const metadata = Symbol("metadata");
const shape = { id: Scalar.int4, [metadata]: Scalar.text };
const fixtures = Q.values(shape, [{ id: 1 }, { id: 2, [metadata]: "note" }]);
const declared = Q.relation("Rows", shape);
const stored = Q.source("db", ["public", "rows"], shape);
const fromDeclaration = Q.from(declared);
const fromTable = Q.table(stored);
type NamedRow = { readonly id: number };
export type NamedFields = [
  Assert<Equal<Q.Row<typeof fixtures>, NamedRow>>,
  Assert<Equal<Q.Row<typeof fromDeclaration>, NamedRow>>,
  Assert<Equal<Q.Row<typeof fromTable>, NamedRow>>,
];

export function joinedReport(
  codec: Schema.Codec<number, string, "read-code", "write-code">,
) {
  const code = Scalar.make("text", codec);
  const a = Q.from(Q.relation("A", { id: Scalar.int4 }));
  const b = Q.from(Q.relation("B", { id: Scalar.int4, code }));
  const left = Q.leftJoin(
    a,
    b,
    (l, r) => Q.eq(l.id, Q.reinterpret(r.id, Scalar.int4)),
    (l, r) => ({
      id: l.id,
      code: r.code,
      matches: Q.eq(r.code, Q.param("code", code)),
    }),
  );
  const right = Q.rightJoin(
    a,
    b,
    (l, r) => Q.eq(l.id, r.id),
    (l, r) => ({ id: l.id, code: r.code }),
  );
  const full = Q.fullJoin(
    a,
    b,
    (l, r) => Q.eq(l.id, r.id),
    (l, r) => ({ id: l.id, code: r.code }),
  );
  return { left, right, full };
}

type Joins = ReturnType<typeof joinedReport>;
export type JoinContracts = [
  Assert<
    Equal<
      Q.Row<Joins["left"]>,
      {
        readonly id: number;
        readonly code: number | null;
        readonly matches: boolean | null;
      }
    >
  >,
  Assert<
    Equal<
      Q.Row<Joins["right"]>,
      { readonly id: number | null; readonly code: number }
    >
  >,
  Assert<
    Equal<
      Q.Row<Joins["full"]>,
      { readonly id: number | null; readonly code: number | null }
    >
  >,
  Assert<Equal<Q.Needs<Joins["left"]>, "A" | "B">>,
  Assert<Equal<Q.Services<Joins["left"]>, "read-code" | "write-code">>,
  Assert<Equal<Q.Input<Joins["left"]>, { readonly code: number }>>,
];

const a = Q.select(Q.from(Q.relation("A", {})), () => ({
  id: Q.param("a", Scalar.int4),
}));
const b = Q.select(Q.from(Q.relation("B", {})), () => ({
  id: Q.param("b", Scalar.nullable(Scalar.int4)),
}));
const union = Q.distinct(Q.union(a, b));
const intersection = Q.intersect(a, b);
const difference = Q.except(a, b);
export type SetContracts = [
  Assert<Equal<Q.Row<typeof union>, { readonly id: number | null }>>,
  Assert<Equal<Q.Row<typeof intersection>, { readonly id: number }>>,
  Assert<Equal<Q.Row<typeof difference>, { readonly id: number }>>,
  Assert<
    Equal<
      Q.Input<typeof union>,
      { readonly a: number; readonly b: number | null }
    >
  >,
  Assert<Equal<Q.Needs<typeof union>, "A" | "B">>,
];
