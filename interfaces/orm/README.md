# ORM exploration (one round)

> **Prototype, not the API.** Nothing here is adopted. This folder holds one round of evidence
> for a typed ORM surface over the engine: `msgspec.Struct` models, typed expressions in a closed
> grammar, a planner over that grammar, a thread-pool executor, and raw DuckDB SQL as the escape
> hatch. The library's surface in `src/hypersqlite` is unchanged.

- `orm_proto/` — the prototype the experiments run on.
- Experiments E13–E19 in [../../experiments/](../../experiments/README.md).

The documentation set (quickstart, reference, questions, cost) and the scenario sheet recoded on
this surface follow in this folder as the round goes on.
