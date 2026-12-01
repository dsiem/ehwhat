import { Data } from "effect";
import type { Expression, Fields, Keys, SqlType } from "./ir.js";

const sharedCapabilities = [
  "values",
  "join",
  "outerJoin",
  "distinct",
  "union",
  "intersect",
  "except",
  "groupCount",
  "aggregate",
  "order",
  "take",
  "insert",
] as const;

export const sparkCapabilities = Object.freeze(sharedCapabilities);
export const postgresCapabilities = Object.freeze([
  ...sharedCapabilities,
  "returning",
] as const);

export const duckdbCapabilities = postgresCapabilities;

export type Capability = (typeof postgresCapabilities)[number];

export interface PlanOptions {
  readonly singleDomain?: boolean;
}

interface TargetConfig {
  readonly id: string;
  readonly access: "read-only" | "read-write";
  readonly domains: readonly {
    readonly domain: string;
    readonly database: string;
  }[];
}

export interface PostgresTarget extends TargetConfig {
  readonly dialect?: "postgres";
  readonly capabilities: readonly Capability[];
}

export interface SparkTarget extends TargetConfig {
  readonly dialect: "spark";
  readonly capabilities: readonly (typeof sparkCapabilities)[number][];
}

export interface DuckDBTarget extends TargetConfig {
  readonly dialect: "duckdb";
  readonly capabilities: readonly Capability[];
}

export type SqlTarget = PostgresTarget | SparkTarget | DuckDBTarget;
export type Dialect = NonNullable<SqlTarget["dialect"]>;

export type PlanningFailure =
  | "UnresolvedRelation"
  | "AmbiguousRelation"
  | "DuplicateBinding"
  | "CyclicBinding"
  | "IncompatibleBinding"
  | "MissingKeyEvidence"
  | "ScopeEscape"
  | "ParameterConflict"
  | "InvalidExpression"
  | "InvalidIdentifier"
  | "InvalidFixture"
  | "InvalidInsert"
  | "InvalidSetOperation"
  | "InvalidPlanOptions"
  | "ReadOnlyTarget"
  | "IncompatibleSource"
  | "UnsupportedFeature"
  | "MultipleSourceDomains";

export class PlanningError extends Data.TaggedError("PlanningError")<{
  readonly reason: PlanningFailure;
  readonly path: readonly string[];
  readonly message: string;
}> {}

export interface FeatureOrigin {
  readonly capability: Capability;
  readonly path: readonly string[];
}

export interface BindingOrigin {
  readonly relation: string;
  readonly path: readonly string[];
}

export interface SourceOrigin {
  readonly domain: string;
  readonly database: string;
  readonly table: readonly [schema: string, name: string];
  readonly access: "read" | "write";
  readonly path: readonly string[];
}

export interface ParameterOrigin {
  readonly name: string;
  readonly sqlType: SqlType;
  readonly path: readonly string[];
}

export type Cardinality = "zero" | "at-most-one" | "exactly-one" | "unbounded";

export interface DefinitionOrigin {
  readonly name: string;
  readonly path: Path;
  readonly uses: readonly Path[];
}

export interface Explanation {
  readonly target: string;
  readonly dialect: Dialect;
  readonly operation: "read" | "insert";
  readonly singleDomain: boolean;
  readonly definitions: readonly DefinitionOrigin[];
  readonly sources: readonly SourceOrigin[];
  readonly features: readonly FeatureOrigin[];
  readonly bindings: readonly BindingOrigin[];
  readonly parameters: readonly ParameterOrigin[];
  readonly keys: Keys;
  readonly cardinality: Cardinality;
  readonly ordering: "none" | "partial" | "total";
}

export interface SourceAssumption extends SourceOrigin {
  readonly fields: Fields;
  readonly keys: Keys;
}

type Param = Extract<Expression, { _tag: "Param" }>;
type Literal = Extract<Expression, { _tag: "Literal" }>;

export type SqlArgument = (Param | Literal) & {
  readonly nonnegative: boolean;
};

export interface FixtureKey {
  readonly fields: readonly string[];
  readonly rows: readonly (readonly number[])[];
  readonly path: readonly string[];
}

export interface CompiledQuery {
  readonly sql: string;
  readonly arguments: readonly SqlArgument[];
  readonly fields: Fields;
  readonly sources: readonly SourceAssumption[];
  readonly fixtureKeys: readonly FixtureKey[];
  readonly explanation: Explanation;
}

export type Path = readonly string[];

export function fail(
  reason: PlanningFailure,
  path: Path,
  message: string,
): never {
  throw new PlanningError({ reason, path, message });
}

export function singleDomainPolicy(options: PlanOptions): boolean {
  if (typeof options !== "object" || options === null || Array.isArray(options))
    fail(
      "InvalidPlanOptions",
      ["options"],
      "Expected a planning options object",
    );
  for (const [key, value] of Object.entries(options)) {
    if (key !== "singleDomain" || typeof value !== "boolean")
      fail(
        "InvalidPlanOptions",
        ["options", key],
        "Use the boolean singleDomain option to restrict source domains",
      );
  }
  return (
    Object.hasOwn(options, "singleDomain") && options.singleDomain === true
  );
}

export function postgresTypeName(type: SqlType, path: Path = []): string {
  // PostgreSQL resolves these SQL type keywords to built-ins regardless of
  // search_path. The name text needs an explicit schema.
  switch (type) {
    case "text":
      return "pg_catalog.text";
    case "int4":
      return "int";
    case "int8":
      return "bigint";
    case "numeric":
      return "numeric";
    case "boolean":
      return "boolean";
    default:
      return fail("InvalidExpression", path, "Unknown PostgreSQL scalar type");
  }
}
