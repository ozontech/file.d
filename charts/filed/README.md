# Helm Chart

Install [Helm](https://helm.sh/docs/intro/install/)

```shell
cd charts/filed

helm dependency update
```

## Examples for Minikube

Install [Minikube](https://minikube.sigs.k8s.io/docs/start/)

### Install collectors and storage for k8s-logs

```shell
helm upgrade --install k8s-logs . -f values.minikube.k8s-logs.yaml

kubectl port-forward svc/k8s-logs-elasticsearch 9200:9200

curl -X GET "http://localhost:9200/k8s-logs/_search/?size=10" -H 'Content-Type: application/json' -d '{
  "query": {
    "match": {
      "k8s_namespace": "ingress-nginx"
    }
  }
}'
```

### Collect logs from Web

```shell
helm upgrade --install web-logs . -f values.minikube.web-logs.yaml

curl --resolve "web-logs.local:80:$( minikube ip )" -H 'Content-Type: application/json' 'http://web-logs.local/?env=cli' -d \
'{"message": "Test event", "level": "info"}'

kubectl port-forward svc/web-logs-elasticsearch 9201:9200

curl -X GET "http://localhost:9201/web-logs-filed/_search/?size=10" -H 'Content-Type: application/json' -d '{
  "sort": [
    {"time": {"order":"desc"}}
  ]
}'
```

## Probes

The chart can configure Kubernetes startup, readiness, and liveness probes for
the File.d container. All probes are disabled by default and hit the admin HTTP
server (port `metrics` = 9000) when enabled:

- `startupProbe` checks `/ready` and succeeds only after all pipelines and their
  plugins have been initialized.
- `readinessProbe` checks `/ready` and reflects whether File.d is ready to accept events.
- `livenessProbe` checks `/live` and reflects whether the process is alive.

| Parameter | Probe | Default | Description |
|-----------|-------|---------|-------------|
| `startupProbe.enabled` | startup | `false` | Enable or disable the startup probe |
| `startupProbe.httpGet.path` | startup | `/ready` | HTTP path to probe |
| `startupProbe.httpGet.port` | startup | `metrics` | Named container port to probe |
| `startupProbe.periodSeconds` | startup | `10` | How often to perform the probe |
| `startupProbe.timeoutSeconds` | startup | `3` | Probe timeout |
| `startupProbe.failureThreshold` | startup | `30` | Consecutive failures before the pod is restarted |
| `startupProbe.successThreshold` | startup | `1` | Consecutive successes for the probe to be considered successful |
| `readinessProbe.enabled` | readiness | `false` | Enable or disable the readiness probe |
| `readinessProbe.httpGet.path` | readiness | `/ready` | HTTP path to probe |
| `readinessProbe.httpGet.port` | readiness | `metrics` | Named container port to probe |
| `readinessProbe.periodSeconds` | readiness | `10` | How often to perform the probe |
| `readinessProbe.timeoutSeconds` | readiness | `3` | Probe timeout |
| `readinessProbe.failureThreshold` | readiness | `3` | Consecutive failures before the pod is marked unready |
| `readinessProbe.successThreshold` | readiness | `1` | Consecutive successes for the probe to be considered successful |
| `livenessProbe.enabled` | liveness | `false` | Enable or disable the liveness probe |
| `livenessProbe.httpGet.path` | liveness | `/live` | HTTP path to probe |
| `livenessProbe.httpGet.port` | liveness | `metrics` | Named container port to probe |
| `livenessProbe.periodSeconds` | liveness | `10` | How often to perform the probe |
| `livenessProbe.timeoutSeconds` | liveness | `3` | Probe timeout |
| `livenessProbe.failureThreshold` | liveness | `3` | Consecutive failures before the pod is restarted |
| `livenessProbe.successThreshold` | liveness | `1` | Consecutive successes for the probe to be considered successful |

## TODO

- [ ] export metrics
- [ ] basics prometheus rules
- [ ] throttle with redis limiter_backend
