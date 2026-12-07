# Basic example

Defines two job kinds (`greet` and `cleanup`) and registers them with one
`Skiplane`. It enqueues a batch plus a deduplicated job, runs a worker until
the queue is empty, then prints metrics and prunes finished jobs. The script
exits on its own.

## Run

```bash
# from the project root
docker compose up -d db
POSTGRES_URL="postgres://postgres:postgres@localhost:5432/skiplane" npm run example:basic
docker compose down
```

You will see:

- `greet` jobs completing, one randomly returning `retry()` (no attempt used)
  and the empty name returning `fail()` (permanent).
- The second `cleanup` enqueue deduplicated into the first.
- Final status counts and the number of pruned rows.
