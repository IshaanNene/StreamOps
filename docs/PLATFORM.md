# Connectors, bring your own cloud, and the assistant

Status: 28 December 2026. This extends [SPEC.md](SPEC.md). Each part says what is built.

## 1. Connectors

No product can ship and maintain an adapter for every system. StreamOps speaks a few open protocols instead, and each protocol reaches many systems.

| Protocol | Reaches | Status |
|---|---|---|
| Kafka protocol, with TLS and SASL | Apache Kafka (tested with 4.3). Redpanda and hosted Kafka that accepts SASL PLAIN or SCRAM should work, but are untested | Built |
| OpenAI-style chat completions | Ollama, vLLM, LM Studio, hosted models | Built, for the assistant |
| Anthropic Messages API | Claude | Built, for the assistant |
| Prometheus text format | Prometheus, Grafana, and agents that scrape Prometheus endpoints | Built, at `/metrics` |
| PostgreSQL protocol | The bundled sink database, as the destination of a pipeline. Your own database is not supported yet, and will need the [replay ledger table](SPEC.md#6-data-model) | Built |
| Kafka Connect REST API | Databases, queues and SaaS tools that already have a Kafka Connect connector | Planned |
| S3 API | Object stores | Planned, milestone 5 |
| OTLP | Tracing and log backends | Planned, milestone 4 |
| Signed webhooks | Chat, paging and ticketing tools | Planned, after incidents (milestone 4) |

**Rules for a connector**

- It is described by a manifest: name, protocol, settings as JSON Schema, and which settings are secret. The console draws its form from the manifest, so a new connector needs no console change.
- It must pass a connection test before it can be saved. The test reports which step failed: name lookup, TLS, login or permission.
- Secrets are write-only. The API returns whether one is set, never its value.
- Kafka Connect connectors run in the user's own Connect cluster. StreamOps manages them and does not host their code.

**What is not promised:** exactly-once delivery through a third-party connector. Each one states its own guarantee.

### Using your own Kafka

Set these in `.env` next to `compose.yaml`. The bundled broker keeps running but is not used.

| Variable | Example |
|---|---|
| `STREAMOPS_KAFKA_BROKERS` | `broker-1.example.com:9093,broker-2.example.com:9093` |
| `STREAMOPS_KAFKA_TLS` | `true` |
| `STREAMOPS_KAFKA_SASL_MECHANISM` | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` |
| `STREAMOPS_KAFKA_USERNAME`, `STREAMOPS_KAFKA_PASSWORD` | |

The generator uses the same settings, and it writes test events. Point it at a cluster where that is acceptable.

## 2. Bring your own cloud (planned)

The data plane runs in the customer's cloud account. A hosted control plane sees metadata only.

| Stays in the customer's account | Crosses to the hosted control plane |
|---|---|
| Message keys, headers and payloads | Service health, throughput and lag |
| Failed events and replay data | Topic, group and pipeline names |
| Credentials for Kafka, databases and object stores | Pipeline specs, without secrets |
| Logs and traces | Incident titles and states |

**How it works**

- An agent in the customer's network opens one outbound connection over TLS. There are no inbound ports, no VPC peering, and no cross-account role for StreamOps.
- The control plane sends desired state. The agent checks it against a local policy, applies it, and reports what it observed. This is the reconciler from SPEC section 3.3, split at the network boundary.
- When the console shows a payload, the browser fetches it from the agent inside the customer's network. It never passes through the hosted side.
- If the hosted side is unreachable, pipelines keep running. Only changes wait.

**Needs first:** milestone 6 (Kubernetes, login and roles), tenant isolation, agent identity and rotation, and signed releases.

**Open questions:** topic names can be sensitive, so a customer may need them hashed. Browser access to the agent needs a private DNS name and certificate.

## 3. Assistant (built)

A chat panel in the console that answers questions about this installation. It can use a local model or a hosted one.

| Variable | Meaning | Default |
|---|---|---|
| `STREAMOPS_LLM_PROVIDER` | `ollama`, `openai` (any compatible server), `anthropic` or `off` | `ollama` |
| `STREAMOPS_LLM_BASE_URL` | Server address | Ollama on this machine, or the provider's own |
| `STREAMOPS_LLM_MODEL` | Model name | First installed Ollama model; `claude-opus-5-6` for `anthropic` |
| `STREAMOPS_LLM_API_KEY` | Key for a hosted model | |
| `STREAMOPS_LLM_SHARE_MESSAGES` | Whether the model may read Kafka messages | `true` for a server on this machine or a private network, otherwise `false` |

**Design**

- **Read-only.** Its tools read health, topics, messages, consumer groups, pipelines and generator runs. None of them changes anything, so a malicious message in a topic cannot make it act.
- **No links or images in answers.** A malicious message could otherwise use one to send data out.
- **It looks before it answers.** Each lookup is listed above the answer and links to the page with the same data.
- **Payloads stay local by default.** With a hosted model, metadata such as topic names is sent to that provider. Message contents are not, unless the operator turns that on. The panel always says where questions go.
- **Keys stay on the server.** They come from the environment and never reach the browser.
- **Nothing is stored.** The conversation lives in the browser tab.
- Limits: 8 rounds of lookups, 3 minutes, 4 conversations at once, and 16 KB from each lookup.

**Later:** drafting changes such as a pipeline fix. The assistant would fill in the normal form, and a person would submit it.

## 4. Pricing (proposal)

Nothing is sold today. The prices on the site are proposals and live in `site/content/pricing.ts`.

- **Community:** everything in this repository, free under the MIT licence.
- **BYOC:** a flat monthly price for each data plane. There is no charge for data volume, because the customer already pays for the infrastructure that carries it.
- **Enterprise:** single sign-on, audit export and support terms.
