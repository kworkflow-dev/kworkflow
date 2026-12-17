# End-to-end demo

Status: written for someone new to the project
([#91](https://github.com/jayaras/kagent-workflows/issues/91)). Each step uses a script or
example the end-to-end tests run, but nobody has yet run the whole walkthrough from these
instructions alone. Fix this page where it is wrong.

The demo takes about 30 minutes and shows these steps:

1. A pull request starts a review run.
2. The agent asks a reviewer a question. While the run waits, kagent suspends the agent's
   session to zero compute.
3. The reviewer answers in the inbox, and the agent resumes.
4. A high-risk review waits for a person's approval, then for CI to pass on the commit.
5. You kill the worker in the middle, and the run carries on with no duplicate step.
6. The audit log shows who decided what.

## You need

- Docker, `kind`, `kubectl`, `helm`, `gh` (logged in),
  `jq` and `openssl`.
- An LLM provider key for kagent.
- A GitHub fine-grained token with read-only Pull requests and Contents permissions on one
  repository, and a pull request in that repository.
- The repository and its images are private today, so build the image locally as step 2
  does.

## 1. A cluster and Temporal

```sh
export KUBECONFIG=$PWD/kind-kw-e2e.kubeconfig
bash test/e2e/env.sh up "$KUBECONFIG"
```

The script starts Temporal's dev server in Docker with the namespace and search attributes
kagent-workflows needs. It also creates a kind cluster with the CRDs and a `kagent`
namespace.

## 2. kagent and kagent-workflows

Install kagent v1.0.1 into the cluster by its install guide, with ServiceAccount auth on
(`config.server.auth.serviceAccount.authority: kubernetes`) and a ModelConfig for your
provider. Then build the image, load it into kind and install the chart, as
`test/e2e/smoke-deploy.sh` does:

```sh
bash test/e2e/smoke-deploy.sh "$KUBECONFIG"
```

The smoke script also tests the install and a Temporal outage. It leaves the release
installed, with an inbox token for the user `alice`. Check that the pods are ready, and read
the token:

```sh
kubectl -n kagent-workflows get pods
kubectl -n kagent-workflows get secret inbox-tokens -o jsonpath='{.data.tokens\.json}' | base64 -d
```

## 3. The review workflow

Follow [`examples/pr-review/README.md`](../examples/pr-review/README.md). Create the
`github-mcp` and `github-hook` Secrets, fill in the Harness's worker pool and snapshot
location, and apply `github-mcp.yaml`, `agent.yaml` and `ci.yaml`. `ci.yaml` is the version
that also waits for CI. In its `reviewers` policy, set the user to `alice`, the inbox
token's user.

## 4. Open a pull request

GitHub can't reach a kind cluster, so replay a real pull request as a signed delivery:

```sh
kubectl -n kagent-workflows port-forward svc/kagent-workflows-server 8080:8080 &
GITHUB_WEBHOOK_SECRET=$(kubectl -n kagent get secret github-hook -o jsonpath='{.data.current}' | base64 -d) \
  bash test/e2e/send-github-pr.sh <owner/repo> <number> http://localhost:8080
```

The server answers 202 with the run's ID.

## 5. Answer the agent

Open the inbox at `http://localhost:8080` with alice's inbox token. The agent's question
appears there, and its session stays suspended while it waits. Answer it, and the agent
resumes in the same session.

## 6. Approve, and wait for CI

If the agent rates the risk high, an approval appears in the inbox. Approve it. The run
then waits for a successful GitHub Actions suite on the pull request's head commit. Replay
that suite:

```sh
bash test/e2e/send-github-check-suite.sh <owner/repo> <head sha> http://localhost:8080
```

## 7. Kill the worker mid-run

At any point while the run waits, delete the worker pod:

```sh
kubectl -n kagent-workflows delete pod -l app.kubernetes.io/component=worker
```

The Deployment replaces the pod, and the run continues from where it was. It opens no
second agent session and asks no question twice. Temporal's UI at `http://localhost:8233`
shows the run's history, with each step once.

## 8. Who decided what

```sh
kubectl -n kagent-workflows logs deploy/kagent-workflows-worker | grep '"audit":true'
```

Each line names the task, the responder, the decision and when.

## Clean up

```sh
bash test/e2e/env.sh down "$KUBECONFIG"
```
