# A NetworkPolicy for Temporal's frontend

Any client that reaches Temporal's frontend can poll the worker's task queue and decide
human tasks.
`network-policy.yaml` admits only kworkflow and Temporal's own services to the
frontend and the internal-frontend.
[Who can decide tasks through Temporal](../../docs/operations.md#who-can-decide-tasks-through-temporal)
explains each rule, what was checked, and the other mitigations.

## Fill in

- `temporal`, the namespace and the `app.kubernetes.io/instance` label, if Temporal's
  release or namespace has another name.
- `kworkflow` in the `namespaceSelector`, if kworkflow runs in another
  namespace.
- Remove `web` and `admintools` from the lists to keep the UI and the admin-tools pod out.
- Add a rule for each other namespace that runs a kworkflow release, and for the
  ingress controller's namespace if Temporal's frontend has an Ingress.

The cluster's CNI must enforce NetworkPolicy.
