# StreamOps

An open source console for Kafka event pipelines. Draw a pipeline and run it on Flink, search a topic, open a broken event, fix the pipeline and send the failed events again, see which consumers are behind, and ask questions with a language model you choose.

Milestones 1 to 3 of 7 are built. Tracing, logs and incidents are designed but not written. See [the specification](docs/SPEC.md).

## Run it

You need Docker with Compose, and about 5 GB of memory for it. The first start builds the images.

```bash
docker compose up -d
```

Open <http://localhost:3000>, go to **Event generator** and start a run. Follow the link in the **Malformed** column to see the broken orders.

Then go to **Pipelines**, choose **New pipeline**, and save and deploy the example. It checks each order, works out its total and stores it in PostgreSQL. Orders that fail go to a topic of their own.

To see a failure repaired, change the `price` step to `event.amount_cents - event.discount.amount_cents` and deploy that. Orders without a discount now fail. **Failed events** on the pipeline's page groups them by cause. Put the old expression back in a new version, choose the cause, check what the new version would do with those orders, and send them again. Each one ends with an outcome that was read back from the destination.

If a port is taken, set `CONSOLE_PORT`, `API_PORT` or `KAFKA_PORT`. Everything binds to `127.0.0.1`, because there is no login.

`docker compose down` stops it and keeps the data. Adding `-v` deletes the data.

## Settings

Copy `.env.example` to `.env`. Every setting is optional.

- **Your own Kafka:** set the brokers, and TLS or SASL if it needs them.
- **Assistant:** it uses Ollama on your machine by default. It can also use Claude, or any server with an OpenAI-style API. A hosted model can't read Kafka messages unless you allow it.
  On Linux, start Ollama with `OLLAMA_HOST=0.0.0.0` so the container can reach it, and block port 11434 from other machines.
- **Prometheus:** scrape `http://localhost:8080/metrics`.

[docs/PLATFORM.md](docs/PLATFORM.md) explains the connector, bring-your-own-cloud and assistant design.

## Layout

| Folder | Contents |
|---|---|
| `console/` | Web console, Next.js |
| `control-plane/` | API, Go. Database migrations are in `internal/store/migrations` |
| `generator/` | Sample order generator, Go |
| `jobs/` | The Flink job that runs every pipeline, Java |
| `spec/` | OpenAPI contract that the Go and TypeScript types come from, and test cases shared by Go and Java |
| `site/` | Marketing site, Next.js, builds to static files |
| `docs/` | Specification and platform design |

## Develop

Needs Go 1.27, Node 22, pnpm and Java 17.

```bash
make -j4 test
```

```bash
make test-integration
```

```bash
make test-pipelines
```

`make test` needs no Docker: the Go tests talk to an in-process Kafka. `make test-integration` starts a real Kafka and PostgreSQL. `make test-pipelines` kills parts of the running stack while a pipeline works and while it replays failed events, then checks every order. It needs all four of the task slots, so stop your own pipelines first. CI runs the first on Linux, macOS and Windows, each on Intel and ARM, and the Go tests also as a 32-bit build on one CPU. macOS on ARM runs once a day on `main` instead of on every pull request, because GitHub is often short of those machines. The Java tests and the other two commands run on Linux only.

After editing `spec/openapi.yaml`, run `make generate`. `make site` serves the marketing site at <http://localhost:3001>.
