import { Effect } from "effect";
import { Compute, Q, Scalar, postgresCapabilities } from "ehwhat";
import { makeDatabase } from "./database.js";

const users = Q.values({ name: Scalar.text }, [{ name: "Mei" }]);

const program = Effect.gen(function* () {
  const { sql } = yield* makeDatabase;
  const compute = Compute.make(sql, {
    database: "postgres",
    target: {
      id: "quickstart",
      access: "read-only",
      capabilities: postgresCapabilities,
      domains: [],
    },
  });
  return yield* compute.run(users);
});

console.log(await Effect.runPromise(Effect.scoped(program)));
