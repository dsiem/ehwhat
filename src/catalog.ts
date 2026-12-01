import { Data } from "effect";
import type { Fields, SqlType } from "./ir.js";

export class CatalogError extends Data.TaggedError("CatalogError")<{
  readonly source: string;
  readonly path: readonly string[];
  readonly message: string;
}> {}

export interface CatalogField {
  readonly type: string | null;
  readonly required: boolean;
  readonly compatibleCollation: boolean;
}

export function fieldMismatch(
  fields: Fields,
  columns: ReadonlyMap<string, CatalogField>,
  textCollation: string,
  typeName: (type: SqlType) => string = (type) => type,
): string | undefined {
  for (const [name, field] of Object.entries(fields)) {
    const column = columns.get(name);
    const type = typeName(field.sqlType);
    if (column?.type !== type || (!field.nullable && !column.required)) {
      return `Column ${name} must be ${type}${field.nullable ? "" : " NOT NULL"}`;
    }
    if (field.sqlType === "text" && !column.compatibleCollation)
      return `Text column ${name} must use ${textCollation}`;
  }
}
