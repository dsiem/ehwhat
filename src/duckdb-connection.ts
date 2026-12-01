import { Effect, type Scope } from "effect";
import type { Connection } from "effect/sql/SqlConnection";
import { SqlError, UnknownError } from "effect/sql/SqlError";

type PreparedRead = (
  parameters: readonly unknown[],
) => Effect.Effect<readonly object[], SqlError>;

type Prepare = (
  text: string,
) => Effect.Effect<PreparedRead, SqlError, Scope.Scope>;

export const duckDBPreparers = new WeakMap<Connection, Prepare>();

export function prepareDuckDB(connection: Connection, text: string) {
  const prepare = duckDBPreparers.get(connection);
  return prepare
    ? prepare(text)
    : Effect.fail(
        new SqlError({
          reason: new UnknownError({
            cause: undefined,
            operation: "prepare",
            message:
              "Preparing a DuckDB query requires the ehwhat/duckdb client",
          }),
        }),
      );
}
