import type { Schema } from "effect";
import type {
  Column,
  ColumnStorage,
  ColumnValue,
  Fields,
  JoinKind,
  SetOperator,
  StorageMismatch,
} from "./ir.js";
import { sameStorage } from "./ir.js";
import * as Scalar from "./scalar.js";

type CompatibleColumn<C extends Column> = Column & {
  readonly sqlType: C["sqlType"];
  readonly representation: C["representation"];
  readonly nullable: C["nullable"] extends false ? false : boolean;
  readonly schema: Column["schema"] & { readonly Type: ColumnValue<C> };
};
export type CompatibleFields<F extends Fields> = {
  readonly [K in keyof F]: CompatibleColumn<F[K]>;
};

export function descriptorAccepts(
  expected: ColumnStorage,
  actual: ColumnStorage,
): boolean {
  return (
    sameStorage(expected, actual) && (expected.nullable || !actual.nullable)
  );
}

type SqlFields<F extends Fields> = {
  [K in keyof F as K extends string | number ? `${K}` : never]: F[K];
};
type InsertColumnMismatch<Target, Input> = Target extends Column
  ? [Input] extends [CompatibleColumn<Target>]
    ? never
    : true
  : true;
type InsertShapeMismatch<
  Target extends Fields,
  Input extends Fields,
> = {} extends Input
  ? true
  : {
      [K in keyof Input]-?: K extends keyof Target
        ? InsertColumnMismatch<Target[K], Exclude<Input[K], undefined>>
        : true;
    }[keyof Input];
export type InsertMismatch<
  Target extends Fields,
  Input extends Fields,
> = Target extends unknown
  ? Input extends unknown
    ? InsertShapeMismatch<SqlFields<Target>, SqlFields<Input>>
    : never
  : never;

export type NullableField<C extends Column> = C extends {
  readonly nullable: true;
}
  ? C
  : Scalar.Scalar<
      C["sqlType"],
      Schema.NullOr<C["schema"]>,
      true,
      C["representation"]
    >;

export function nullableField<C extends Column>(column: C): NullableField<C> {
  if (!Scalar.isScalar(column))
    throw new TypeError("Expected a scalar descriptor");
  return (
    column.nullable ? column : Scalar.nullable(column)
  ) as NullableField<C>;
}

type Padded<F extends Fields> = {
  readonly [K in keyof F]: NullableField<F[K]>;
};
function paddedFields(fields: Fields): Fields {
  return Object.freeze(
    Object.fromEntries(
      Object.entries(fields).map(([field, column]) => [
        field,
        nullableField(column),
      ]),
    ),
  );
}

export type JoinFields<
  K extends JoinKind,
  L extends Fields,
  R extends Fields,
> = readonly [
  K extends "right" | "full" ? Padded<L> : L,
  K extends "left" | "full" ? Padded<R> : R,
];

export function joinProjectionFields<
  K extends JoinKind,
  L extends Fields,
  R extends Fields,
>(kind: K, left: L, right: R): JoinFields<K, L, R>;
export function joinProjectionFields(
  kind: JoinKind,
  left: Fields,
  right: Fields,
) {
  return [
    kind === "right" || kind === "full" ? paddedFields(left) : left,
    kind === "left" || kind === "full" ? paddedFields(right) : right,
  ] as const;
}

type SetColumnMismatch<
  Op extends SetOperator,
  L extends Column,
  R extends Column,
> = L extends unknown
  ? R extends unknown
    ? | StorageMismatch<L, R>
      | (Op extends "union"
          ? [NonNullable<ColumnValue<L>>, NonNullable<ColumnValue<R>>] extends [
              NonNullable<ColumnValue<R>>,
              NonNullable<ColumnValue<L>>,
            ]
            ? never
            : true
          : never)
    : never
  : never;

// Every possible pair of query shapes must have the same named columns.
export type SetMismatch<
  Op extends SetOperator,
  L extends Fields,
  R extends Fields,
> = L extends unknown
  ? R extends unknown
    ? | Exclude<keyof L, keyof R>
      | Exclude<keyof R, keyof L>
      | {
          [K in keyof L & keyof R]: SetColumnMismatch<Op, L[K], R[K]>;
        }[keyof L & keyof R]
    : never
  : never;

export function validateSetOperands(
  operator: SetOperator,
  left: Fields,
  right: Fields,
): string | undefined {
  for (const [field, lhs] of Object.entries(left)) {
    const rhs = right[field];
    if (!Object.hasOwn(right, field) || !rhs) {
      return `Right operand of ${operator} is missing field ${JSON.stringify(field)}`;
    }
    if (!sameStorage(lhs, rhs)) {
      return `Field ${JSON.stringify(field)} has incompatible storage types or representations for ${operator}`;
    }
    if (
      operator === "union" &&
      (!Scalar.isScalar(lhs) ||
        !Scalar.isScalar(rhs) ||
        lhs.baseSchema !== rhs.baseSchema)
    ) {
      return `UNION field ${JSON.stringify(field)} requires the same underlying codec on both operands`;
    }
  }
  const extra = Object.keys(right).find((field) => !Object.hasOwn(left, field));
  return extra === undefined
    ? undefined
    : `Right operand of ${operator} has extra field ${JSON.stringify(extra)}`;
}

type UnionFields<L extends Fields, R extends Fields> = {
  readonly [K in keyof L]: K extends keyof R
    ? true extends R[K]["nullable"]
      ? NullableField<L[K]>
      : L[K]
    : L[K];
};

export type SetFields<
  Op extends SetOperator,
  L extends Fields,
  R extends Fields,
> = Op extends "union" ? UnionFields<L, R> : L;

export function setOutputFields<
  Op extends SetOperator,
  L extends Fields,
  R extends Fields,
>(operator: Op, left: L, right: R): SetFields<Op, L, R>;
export function setOutputFields(
  operator: SetOperator,
  left: Fields,
  right: Fields,
) {
  if (operator !== "union") return left;
  return Object.freeze(
    Object.fromEntries(
      Object.entries(left).map(([name, column]) => [
        name,
        Object.hasOwn(right, name) && right[name]?.nullable
          ? nullableField(column)
          : column,
      ]),
    ),
  );
}
