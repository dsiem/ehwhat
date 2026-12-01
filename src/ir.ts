import type { Schema } from "effect";

export type SqlType = "text" | "int4" | "int8" | "numeric" | "boolean";
export type Representation = SqlType | symbol;
export interface ColumnStorage {
  readonly sqlType: SqlType;
  readonly representation: Representation;
  readonly nullable: boolean;
}
type Different<A, B> = A extends unknown
  ? B extends unknown
    ? [A, B] extends [B, A]
      ? never
      : true
    : never
  : never;

export type StorageMismatch<L extends ColumnStorage, R extends ColumnStorage> =
  | Different<L["sqlType"], R["sqlType"]>
  | Different<L["representation"], R["representation"]>;

export function sameStorage(
  left: ColumnStorage,
  right: ColumnStorage,
): boolean {
  return (
    left.sqlType === right.sqlType &&
    left.representation === right.representation
  );
}

export interface Column extends ColumnStorage {
  readonly pureEncoder: boolean;
  readonly schema: Schema.Codec<unknown, unknown, unknown, unknown>;
}
export type ColumnValue<C extends Column> = C["schema"]["Type"];
export type SqlFieldName<K> = `${Extract<K, string | number>}`;
export type Fields = Readonly<Record<string, Column>>;
export type NamedFields<F extends Fields> = {
  [K in keyof F as SqlFieldName<K>]: F[K];
};
export type Keys = readonly (readonly string[])[];
export interface Relation {
  readonly identity: string | symbol;
  readonly id: symbol;
  readonly name: string;
  readonly fields: Fields;
  readonly keys: Keys;
}
export interface Source {
  readonly domain: string;
  readonly table: readonly string[];
  readonly fields: Fields;
  readonly keys: Keys;
}
export type AggregateArgument = {
  readonly binder: symbol;
  readonly expression: Expression;
};
export type AggregateCall =
  | { readonly name: "count"; readonly argument?: AggregateArgument }
  | {
      readonly name: "sum" | "avg" | "min" | "max";
      readonly argument: AggregateArgument;
    };
export type ScalarCall =
  | {
      readonly _tag: "ScalarCall";
      readonly operator: "and" | "or";
      readonly args: readonly Expression[];
    }
  | {
      readonly _tag: "ScalarCall";
      readonly operator: "not";
      readonly args: readonly [Expression];
    }
  | {
      readonly _tag: "ScalarCall";
      readonly operator:
        | "ne"
        | "lt"
        | "lte"
        | "gt"
        | "gte"
        | "like"
        | "add"
        | "subtract"
        | "multiply"
        | "divide"
        | "mod";
      readonly args: readonly [Expression, Expression];
    }
  | {
      readonly _tag: "ScalarCall";
      readonly operator: "between";
      readonly args: readonly [Expression, Expression, Expression];
    }
  | {
      readonly _tag: "ScalarCall";
      readonly operator: "inList";
      readonly args: readonly [Expression, ...Expression[]];
    };
export type ScalarOperator = ScalarCall["operator"];
export type Expression =
  | ScalarCall
  | ({ readonly _tag: "AggregateCall"; readonly scope: symbol } & AggregateCall)
  | { readonly _tag: "Column"; readonly binder: symbol; readonly name: string }
  | {
      readonly _tag: "Param";
      readonly id: symbol;
      readonly name: string;
      readonly column: Column;
    }
  | {
      readonly _tag: "Literal";
      readonly value: unknown;
      readonly column: Column;
    }
  | {
      readonly _tag: "Eq";
      readonly left: Expression;
      readonly right: Expression;
    }
  | { readonly _tag: "IsNull"; readonly expression: Expression }
  | {
      readonly _tag: "Reinterpret";
      readonly expression: Expression;
      readonly column: Column;
    };
export type Projection = Readonly<Record<string, Expression>>;
export interface Sort {
  readonly expression: Expression;
  readonly direction: "ASC" | "DESC";
}
export interface Binding {
  readonly relation: Relation;
  readonly implementation: RelNode;
}
interface Output {
  readonly fields: Fields;
}
export type GroupOperation =
  | { readonly _tag: "Aggregate" }
  | { readonly _tag: "GroupCount"; readonly countName: string };
export type JoinKind = "inner" | "left" | "right" | "full";
export type SetOperator = "union" | "intersect" | "except";
export type RelNode = Output &
  (
    | { readonly _tag: "From"; readonly relation: Relation }
    | { readonly _tag: "Table"; readonly source: Source }
    | {
        readonly _tag: "Values";
        readonly rows: readonly Readonly<Record<string, unknown>>[];
        readonly keys: Keys;
      }
    | {
        readonly _tag: "Where";
        readonly input: RelNode;
        readonly binder: symbol;
        readonly predicate: Expression;
      }
    | {
        readonly _tag: "Select";
        readonly input: RelNode;
        readonly binder: symbol;
        readonly projection: Projection;
      }
    | {
        readonly _tag: "Join";
        readonly kind: JoinKind;
        readonly left: RelNode;
        readonly right: RelNode;
        readonly leftBinder: symbol;
        readonly rightBinder: symbol;
        readonly on: Expression;
        readonly projection: Projection;
      }
    | { readonly _tag: "Distinct"; readonly input: RelNode }
    | {
        readonly _tag: "Set";
        readonly operator: SetOperator;
        readonly left: RelNode;
        readonly right: RelNode;
      }
    | (GroupOperation & {
        readonly input: RelNode;
        readonly binder: symbol;
        readonly group: Projection;
        readonly keyFields: Fields;
        readonly keyBinder: symbol;
        readonly aggregateScope: symbol;
        readonly projection: Projection;
      })
    | {
        readonly _tag: "Order";
        readonly input: RelNode;
        readonly binder: symbol;
        readonly order: readonly Sort[];
      }
    | {
        readonly _tag: "Take";
        readonly input: RelNode;
        readonly limit: Expression;
      }
    | {
        readonly _tag: "Provide";
        readonly input: RelNode;
        readonly bindings: readonly Binding[];
      }
  );
export interface Insert {
  readonly _tag: "Insert";
  readonly target: Source;
  readonly returning?: {
    readonly binder: symbol;
    readonly projection: Projection;
  };
  readonly input: RelNode;
  readonly fields: Fields;
}
export type Operation = RelNode | Insert;
