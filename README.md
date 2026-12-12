# managed-flink-sql-demo

**From clickstream to customer insight in six SQL statements.** A runnable example of a Flink
SQL enrichment job on your own Kubernetes: no custom JAR, submitted and tracked through
**Confluent Manager for Apache Flink (CMF)** against a real **Confluent Platform** backend.

📝 Write-up: **https://ohad-israeli.github.io/projects/managed-flink-sql-demo**

## What this demonstrates

- **Plain SQL, no JAR.** A join of a clickstream and a customer table runs as a CMF Statement.
- **Real backend.** Kafka, Schema Registry and Control Center deployed with Confluent for
  Kubernetes (CFK).
- **One cluster, two namespaces.** CMF and the Flink Kubernetes Operator in `flink-sql-demo`,
  Confluent Platform in `confluent`.

```
clicks ─┐
        ├─► Flink SQL join (CMF Statement) ─► customer_click_activity
customers┘            (Kubernetes: CMF + Flink Operator)     (Confluent Platform)
```

## Quick start

You need a machine that can run minikube, plus `kubectl`, `helm` and the Confluent CLI.

```bash
git clone https://github.com/ohad-israeli/managed-flink-sql-demo
cd managed-flink-sql-demo
./scripts/demo.sh start                               # minikube + CFK + CMF/Flink + port-forwards
export CONFLUENT_CMF_URL=http://localhost:8080
./scripts/run-statements.sh <environment> <compute-pool>   # the six statements, in order
./scripts/demo.sh stop                                # pause when done
```

## The key idea

CMF treats everything as a **Statement**. A one-shot `CREATE TABLE` and the long-running join are
the same resource type. The running enrichment shows `Kind: INSERT_INTO`, `Bounded: false` and
`Append only: true`. Parallelism and resources are compute-pool settings, not code.

## What's where

| Path | Purpose |
|------|---------|
| `k8s/confluent-platform.yaml` | CFK resources for Kafka (KRaft), Schema Registry, Control Center |
| `sql/01…06_*.sql` | The six statements: three tables, two seeds, the enrichment join |
| `scripts/demo.sh` | Start or stop minikube, both namespaces and the port-forwards |
| `scripts/run-statements.sh` | Submit the six SQL files as named CMF Statements |
| `WALKTHROUGH.md` | Narrated tour with captured output |

## Troubleshooting

- **UIs unreachable** — re-run `./scripts/demo.sh start` to restore the port-forwards.
- **Not tested:** volume, HA, a multi-node cluster, or a temporal join. Kafka is single-broker.

## License

MIT — see [LICENSE](LICENSE).
