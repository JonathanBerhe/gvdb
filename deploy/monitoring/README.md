# GVDB Grafana Dashboard

Production-ready Grafana dashboard for monitoring GVDB performance and health.

The page [Monitoring](../../docs/operations/monitoring.md) describes the rows of the dashboard and lists every metric that GVDB exports.

## Quick Start with Docker Compose

This folder holds a Docker Compose stack: Prometheus (`prometheus.yml`) and Grafana with the data source and this dashboard provisioned (`provisioning/`, `gvdb-dashboard.json`). Run these commands from the repository root:

```bash
make run             # gvdb-single-node on localhost:50051, metrics on :9090
make monitoring-up   # Prometheus on localhost:9091, Grafana on localhost:3000
```

Open Grafana at http://localhost:3000 and log in with `admin` / `admin`. The dashboard is `GVDB Overview` on the page Dashboards. Prometheus scrapes `host.docker.internal:9090`, which is the server that `make run` started on this host.

To stop everything:

```bash
make stop
make monitoring-down
```

## Manual Setup (Without Docker)

### Install Prometheus

**macOS:**
```bash
brew install prometheus
```

**Linux:**
```bash
wget https://github.com/prometheus/prometheus/releases/download/v2.45.0/prometheus-2.45.0.linux-amd64.tar.gz
tar xvf prometheus-2.45.0.linux-amd64.tar.gz
cd prometheus-2.45.0.linux-amd64
```

**Configure Prometheus** (`prometheus.yml`):
```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'gvdb'
    static_configs:
      - targets: ['localhost:9090']
```

**Start Prometheus:**
```bash
prometheus --config.file=prometheus.yml
```

### Install Grafana

**macOS:**
```bash
brew install grafana
brew services start grafana
```

**Linux:**
```bash
sudo apt-get install -y software-properties-common
sudo add-apt-repository "deb https://packages.grafana.com/oss/deb stable main"
wget -q -O - https://packages.grafana.com/gpg.key | sudo apt-key add -
sudo apt-get update
sudo apt-get install grafana
sudo systemctl start grafana-server
```

**Access Grafana**: http://localhost:3000

## Dashboard Customization

### Add New Panel

1. Click "Add Panel" → "Add new panel"
2. Write PromQL query
3. Configure visualization
4. Save dashboard

### Example Queries

In a cluster, add the `job` label of the proxy to each query on requests, for example `gvdb_requests_total{job="gvdb-proxy"}`. The other programs count the calls that the proxy sends to them.

**Average insert latency:**
```promql
sum(rate(gvdb_request_duration_seconds_sum{operation="Insert"}[5m])) / sum(rate(gvdb_request_duration_seconds_count{operation="Insert"}[5m]))
```

**Total vectors across all collections:**
```promql
sum(gvdb_vector_count)
```

**Error rate percentage:**
```promql
sum(rate(gvdb_requests_total{status!="OK"}[5m])) / sum(rate(gvdb_requests_total[5m])) * 100
```

## Alerting (Optional)

Add alerts for critical conditions:

### High Error Rate Alert

```yaml
groups:
  - name: gvdb_alerts
    interval: 30s
    rules:
      - alert: HighErrorRate
        expr: |
          sum(rate(gvdb_requests_total{status!="OK"}[5m])) /
          sum(rate(gvdb_requests_total[5m])) > 0.05
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "High error rate detected"
          description: "Error rate is {{ $value | humanizePercentage }}"

      - alert: HighLatency
        expr: |
          histogram_quantile(0.99,
            sum(rate(gvdb_request_duration_seconds_bucket{operation="Search"}[5m])) by (le)
          ) > 0.1
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "High search latency detected"
          description: "p99 latency is {{ $value }}s"
```

## Troubleshooting

### Dashboard Shows No Data

1. **Check GVDB is running**: `curl http://localhost:9090/metrics`
2. **Check Prometheus targets**: http://localhost:9091/targets
   - Should show `gvdb` target as "UP"
3. **Check Prometheus scraping**: http://localhost:9091/graph
   - Query: `gvdb_requests_total`

### Metrics Not Updating

- Ensure GVDB metrics server is running on `:9090`
- Check Prometheus scrape interval (default: 15s)
- Verify firewall allows connections to `:9090`

### High Memory Usage in Prometheus

- Reduce retention period: `--storage.tsdb.retention.time=7d`
- Reduce scrape frequency in `prometheus.yml`

## Production Recommendations

1. **Set proper retention**: 15-30 days for Prometheus data
2. **Enable authentication**: Configure Grafana auth (LDAP, OAuth)
3. **Set up alerting**: Configure Alertmanager for critical alerts
4. **Use remote storage**: For long-term metrics (Thanos, Cortex)
5. **Dashboard permissions**: Read-only access for most users
6. **Regular backups**: Export dashboards periodically

## References

- [Prometheus Documentation](https://prometheus.io/docs/)
- [Grafana Documentation](https://grafana.com/docs/)
- [PromQL Basics](https://prometheus.io/docs/prometheus/latest/querying/basics/)
- [Histogram Queries](https://prometheus.io/docs/practices/histograms/)
