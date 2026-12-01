import { Effect, Schema } from "effect";
import { CatalogError, type CatalogField, fieldMismatch } from "./catalog.js";
import type { SourceAssumption } from "./planner-contracts.js";
import type { ExecuteSql } from "./spark.js";
import { identifier, sqlTypeName } from "./sql-dialect.js";

const column = Schema.Struct({
  name: Schema.String,
  nullable: Schema.Boolean,
  type: Schema.Struct({
    name: Schema.String,
    precision: Schema.optionalKey(Schema.Int),
    scale: Schema.optionalKey(Schema.Int),
    collation: Schema.optionalKey(Schema.String),
  }),
});
const describeResult = Schema.decodeUnknownEffect(
  Schema.Tuple([
    Schema.Struct({
      json_metadata: Schema.fromJsonString(
        Schema.Struct({ columns: Schema.Array(column) }),
      ),
    }),
  ]),
);

function mismatch(source: SourceAssumption, message: string) {
  return new CatalogError({
    source: `${source.domain}/${[source.database, ...source.table].join(".")}`,
    path: source.path,
    message,
  });
}

export function validateSparkCatalog<E>(
  execute: ExecuteSql<E>,
  sources: readonly SourceAssumption[],
) {
  return Effect.gen(function* () {
    const observations = new Map<string, ReadonlyMap<string, CatalogField>>();
    for (const source of sources) {
      const table = [source.database, ...source.table]
        .map((name) => identifier("spark", name, source.path))
        .join(".");
      let columns = observations.get(table);
      if (!columns) {
        const rows = yield* execute(
          "DESCRIBE TABLE EXTENDED IDENTIFIER(:table) AS JSON",
          { table },
        );
        const [row] = yield* describeResult(rows).pipe(
          Effect.mapError(() =>
            mismatch(source, "Invalid Spark table metadata"),
          ),
        );
        columns = new Map(
          row.json_metadata.columns.map(({ name, type, nullable }) => [
            name,
            {
              type:
                type.name === "decimal"
                  ? `DECIMAL(${type.precision},${type.scale})`
                  : type.name.toUpperCase(),
              required: !nullable,
              compatibleCollation: type.collation === "UTF8_BINARY",
            },
          ]),
        );
        observations.set(table, columns);
      }
      const issue = fieldMismatch(
        source.fields,
        columns,
        "UTF8_BINARY collation",
        (type) => sqlTypeName("spark", type),
      );
      if (issue) return yield* mismatch(source, issue);
      if (source.keys.length > 0) {
        return yield* mismatch(
          source,
          "Spark catalog metadata cannot verify enforced unique keys",
        );
      }
    }
  });
}
