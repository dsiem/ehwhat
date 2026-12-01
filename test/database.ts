import { PgClient } from "@effect/sql-pg";
import { makePGliteDatabase } from "../support/pglite.js";

export const makeDatabase = makePGliteDatabase(PgClient.makeCompiler());
