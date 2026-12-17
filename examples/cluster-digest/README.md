# Scheduled cluster digest with two agents

Every weekday at 07:00 Paris time, Temporal fires the schedule. The `grafana-reader` agent
asks Grafana's MCP server for the firing alert rules and for the pods that restarted in the
last 24 hours. The `cluster-inspector` agent receives that list as `data`, checks each
workload with kagent's built-in Kubernetes tools, and writes the digest. An editor approves
it in the inbox, and the run's output is the digest text.

## Files

1. `grafana-mcp-values.yaml`. Values for the `grafana-mcp` Helm chart, which runs Grafana's
   `mcp-grafana` server in the cluster.
2. `grafana-mcp.yaml`. The `RemoteMCPServer` that points at the chart's Service and sends
   its caller token.
3. `agents.yaml`. One `Harness` and the two `Agent`s.
4. `workflow.yaml`. The `Workflow` and the `WorkflowTrigger` with the schedule.

## Fill in

- A Grafana service account token with Viewer access, and a caller token for the MCP
  server. The chart reads the caller token bare, and kagent sends it in a header with the
  `Bearer ` prefix, so the Secret holds both forms:

  ```sh
  MCP_TOKEN="$(openssl rand -hex 32)"
  kubectl -n kagent create secret generic grafana-mcp-auth \
    --from-literal=grafana-token="$GRAFANA_SA_TOKEN" \
    --from-literal=server-token="$MCP_TOKEN" \
    --from-literal=authorization="Bearer $MCP_TOKEN"
  ```

- In `grafana-mcp-values.yaml`, `grafana.url`.
- In `agents.yaml`, the Harness's `workerPoolRef` and `snapshotPolicy.location`.
- In `workflow.yaml`, the `editors` users and the `cluster` input.

## Install the MCP server

```sh
helm install grafana-mcp grafana-mcp \
  --repo https://grafana-community.github.io/helm-charts --version 0.34.0 \
  -n kagent -f grafana-mcp-values.yaml
```

The values switch the server to streamable HTTP, turn off its write tools, and allow the
in-cluster `Host` header. The server answers 403 to any other `Host`. The Prometheus query
in `workflow.yaml` needs `kube-state-metrics` behind the Grafana datasource.
