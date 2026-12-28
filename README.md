# StreamOps

An open source console for Kafka event pipelines. Search a topic, open a broken event, see which consumers are behind, and ask questions with a language model you choose.

Milestone 1 of 7 is built. Flink pipelines, replay, tracing and incidents are designed but not written. See [the specification](docs/SPEC.md).

## Run it

You need Docker with Compose. The first start builds the images.

```bash
docker compose up -d
```

Open <http://localhost:3000>, go to **Event generator** and start a run. Follow the link in the **Malformed** column to see the broken orders.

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
| `spec/` | OpenAPI contract that the Go and TypeScript types come from |
| `site/` | Marketing site, Next.js, builds to static files |
| `docs/` | Specification and platform design |

## Develop

Needs Go 1.27, Node 22 and pnpm.

```bash
make -j4 test
```

```bash
make test-integration
```

`make test` needs no Docker: the Go tests talk to an in-process Kafka. `make test-integration` starts a real Kafka and PostgreSQL. CI runs the first on Linux, macOS and Windows, each on Intel and ARM, and as a 32-bit build on one CPU. It runs the second on Linux only.

After editing `spec/openapi.yaml`, run `make generate`. `make site` serves the marketing site at <http://localhost:3001>.
