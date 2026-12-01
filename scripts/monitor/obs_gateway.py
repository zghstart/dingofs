#!/usr/bin/env python3
"""DingoFS 5.3 Alertmanager-compatible webhook receiver & On-Demand Client Detail gateway.

Features:
1. Alertmanager v2 API receiver (`POST /api/v2/alerts`, `GET /api/v2/alerts`, `GET /api/v2/status`)
   closing the loop for Prometheus alerts without adding heavyweight external dependencies.
2. Live HTML `/alerts` page + `/metrics` (`dingofs_alert_receiver_notifications_total`, `active_alerts`).
3. Controlled high-cardinality P2 proxy (`/api/client-detail` & `/client-detail`) polling client
   `/obs/client_detail` JSON endpoints on demand (never exported to Prometheus time series).
"""
import argparse
import html
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
from pathlib import Path
import sys
import threading
import time
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parent))
import runtime_config  # noqa: E402

LOG = logging.getLogger('dingofs.obs_gateway')
MAX_ALERT_HISTORY = 256


class AlertReceiverStore:
    def __init__(self, cluster='default'):
        self.cluster = cluster
        self.lock = threading.Lock()
        self.active = {}
        self.history = []
        self.notifications_total = {}

    def ingest(self, alerts):
        if not isinstance(alerts, list):
            raise ValueError('alerts payload must be a JSON array')
        now = time.time()
        with self.lock:
            for alert in alerts:
                if not isinstance(alert, dict):
                    continue
                labels = alert.get('labels') or {}
                annotations = alert.get('annotations') or {}
                name = str(labels.get('alertname') or 'unknown')
                severity = str(labels.get('severity') or 'warning')
                ends_at = str(alert.get('endsAt') or '')
                status = str(alert.get('status') or ('resolved' if ends_at and ends_at != '0001-01-01T00:00:00Z' and ends_at < time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(now)) else 'firing'))
                fp = str(alert.get('fingerprint') or json.dumps(labels, sort_keys=True))

                key = (name, severity, status)
                self.notifications_total[key] = self.notifications_total.get(key, 0) + 1

                record = {
                    'fingerprint': fp,
                    'alertname': name,
                    'severity': severity,
                    'status': status,
                    'labels': labels,
                    'annotations': annotations,
                    'startsAt': alert.get('startsAt', ''),
                    'endsAt': ends_at,
                    'received_at': now,
                }
                if status == 'firing':
                    self.active[fp] = record
                else:
                    self.active.pop(fp, None)

                self.history.insert(0, record)
                if len(self.history) > MAX_ALERT_HISTORY:
                    del self.history[MAX_ALERT_HISTORY:]
        return len(alerts)

    def snapshot(self):
        with self.lock:
            return {
                'cluster': self.cluster,
                'active_count': len(self.active),
                'active': sorted(self.active.values(), key=lambda x: x['received_at'], reverse=True),
                'history': list(self.history[:100]),
            }

    def metrics(self):
        lines = [
            '# HELP dingofs_alert_receiver_up Whether Alertmanager v2 compatible webhook receiver is healthy.',
            '# TYPE dingofs_alert_receiver_up gauge',
            f'dingofs_alert_receiver_up{{cluster={json.dumps(self.cluster)}}} 1',
            '# HELP dingofs_alert_receiver_active_alerts Active firing alerts grouped by severity.',
            '# TYPE dingofs_alert_receiver_active_alerts gauge',
        ]
        with self.lock:
            sev_counts = {'critical': 0, 'warning': 0, 'info': 0}
            for item in self.active.values():
                s = item['severity']
                sev_counts[s] = sev_counts.get(s, 0) + 1
            for sev, cnt in sorted(sev_counts.items()):
                lines.append(
                    f'dingofs_alert_receiver_active_alerts{{cluster={json.dumps(self.cluster)},severity={json.dumps(sev)}}} {cnt}'
                )
            lines.extend([
                '# HELP dingofs_alert_receiver_notifications_total Total alert webhook notifications received.',
                '# TYPE dingofs_alert_receiver_notifications_total counter',
            ])
            for (name, sev, status), cnt in sorted(self.notifications_total.items()):
                lines.append(
                    f'dingofs_alert_receiver_notifications_total{{cluster={json.dumps(self.cluster)},alertname={json.dumps(name)},severity={json.dumps(sev)},status={json.dumps(status)}}} {cnt}'
                )
        return '\n'.join(lines) + '\n'


class ClientDetailFetcher:
    def __init__(self, targets_path=None, static_clients=None):
        self.targets_path = Path(targets_path) if targets_path else None
        self.static_clients = list(static_clients or [])

    def discover_clients(self):
        addrs = list(self.static_clients)
        if self.targets_path and self.targets_path.exists():
            try:
                groups = json.loads(self.targets_path.read_text(encoding='utf-8'))
                for g in groups:
                    if isinstance(g, dict) and g.get('labels', {}).get('component') == 'client':
                        for t in g.get('targets', []):
                            if t not in addrs:
                                addrs.append(t)
            except Exception as err:
                LOG.warning('failed reading targets.json for client detail: %s', err)
        return addrs

    def fetch_all(self):
        clients = []
        for addr in self.discover_clients():
            url = f'http://{addr}/obs/client_detail'
            try:
                with urllib.request.urlopen(url, timeout=3) as resp:
                    payload = json.loads(resp.read().decode('utf-8'))
                clients.append({'target': addr, 'ok': True, 'data': payload})
            except Exception as err:
                clients.append({'target': addr, 'ok': False, 'error': str(err), 'data': {'summary': {}, 'actors': [], 'recent_events': []}})
        return {'clients': clients, 'fetched_at': time.time()}


class ConfigFetcher:
    def __init__(self, targets_path=None, static_targets=None, flags_fetcher=None):
        self.targets_path = Path(targets_path) if targets_path else None
        self.static_targets = list(static_targets or [])
        self.flags_fetcher = flags_fetcher or runtime_config.fetch_target_flags

    def fetch_all(self):
        entries = runtime_config.load_targets_for_config(self.targets_path, self.static_targets)
        targets = []
        values_by_comp_key = {}
        for entry in entries:
            try:
                flags = self.flags_fetcher(entry['target'])
                targets.append({
                    'target': entry['target'],
                    'component': entry['component'],
                    'node': entry['node'],
                    'fs_id': entry['fs_id'],
                    'ok': True,
                    'flags': flags,
                })
                for item in flags:
                    if not item.get('redacted'):
                        values_by_comp_key.setdefault((entry['component'], item['key']), set()).add(item['value'])
            except Exception as err:
                targets.append({
                    'target': entry['target'],
                    'component': entry['component'],
                    'node': entry['node'],
                    'fs_id': entry['fs_id'],
                    'ok': False,
                    'error': str(err),
                    'flags': [],
                })
        drifted_keys = sorted(
            f'{comp}:{key}'
            for (comp, key), vals in values_by_comp_key.items()
            if len(vals) > 1
        )
        return {
            'targets': targets,
            'drifted_keys': drifted_keys,
            'fetched_at': time.time(),
        }


def render_config_html(bundle):
    rows = []
    drifted = set(bundle.get('drifted_keys') or [])
    for t in bundle.get('targets', []):
        comp = str(t.get('component', ''))
        node = str(t.get('node', ''))
        addr = str(t.get('target', ''))
        if not t.get('ok'):
            err = html.escape(str(t.get('error', 'unreachable')))
            rows.append(
                f'<tr data-comp="{html.escape(comp)}" data-tuned="true" data-drift="false">'
                f'<td>{html.escape(comp)}</td><td>{html.escape(node)}</td><td><code>{html.escape(addr)}</code></td>'
                f'<td colspan="4" style="color:#f87171">抓取失败: {err}</td></tr>'
            )
            continue
        for f in t.get('flags', []):
            key = str(f.get('key', ''))
            is_def = bool(f.get('is_default', True))
            is_drift = f'{comp}:{key}' in drifted
            val = html.escape(str(f.get('value', '')))
            dflt = html.escape(str(f.get('default', '')))
            desc = html.escape(str(f.get('description', '')))
            badge = '' if is_def else '<span style="background:#0284c7;color:#fff;padding:1px 6px;border-radius:4px;font-size:11px;margin-left:6px">tuned</span>'
            drift_badge = '<span style="background:#dc2626;color:#fff;padding:1px 6px;border-radius:4px;font-size:11px;margin-left:6px">drift</span>' if is_drift else ''
            rows.append(
                f'<tr data-comp="{html.escape(comp)}" data-tuned="{"false" if is_def else "true"}" data-drift="{"true" if is_drift else "false"}">'
                f'<td><b>{html.escape(comp)}</b></td><td>{html.escape(node)}</td><td><code>{html.escape(addr)}</code></td>'
                f'<td><code>{html.escape(key)}</code>{badge}{drift_badge}</td>'
                f'<td><code>{val}</code></td><td><small style="color:#94a3b8"><code>{dflt}</code></small></td>'
                f'<td><small style="color:#94a3b8">{desc}</small></td></tr>'
            )
    tbody = ''.join(rows) or '<tr><td colspan="7">未发现可查询的 client/cache/mds 实例</td></tr>'
    return f'''<!doctype html>
<html><head><meta charset="utf-8"><title>DingoFS 5.3 Runtime Config</title>
<style>body{{font-family:system-ui,sans-serif;margin:24px;background:#0f172a;color:#e2e8f0}}
table{{border-collapse:collapse;width:100%;background:#1e293b;margin-top:12px}}
th,td{{border:1px solid #334155;padding:6px 10px;text-align:left;vertical-align:top}}
th{{background:#0f172a;position:sticky;top:0}} a{{color:#38bdf8}}
input,select,label{{margin-right:12px;font-size:14px}}
input[type=text],select{{background:#1e293b;color:#e2e8f0;border:1px solid #475569;padding:5px 8px;border-radius:4px}}</style></head>
<body><h2>DingoFS 5.3 节点运行时配置浏览器 (Redacted gflags)</h2>
<p>实时拉取各节点 <code>/flags?console=1</code>，密钥字段已自动脱敏为 <code>[REDACTED]</code>；无需再 SSH 登录服务器查看参数。
| <a href="/client-detail">按需客户端明细 (/client-detail)</a> | <a href="/alerts">告警闭环历史 (/alerts)</a> | <a href="/api/config">JSON (/api/config)</a></p>
<div>
  <input id="q" type="text" placeholder="搜索参数名 / 值 / 说明..." oninput="filterRows()" style="width:280px">
  <select id="comp" onchange="filterRows()">
    <option value="all">全部组件 (All)</option>
    <option value="client">client</option>
    <option value="cache">cache</option>
    <option value="mds">mds</option>
  </select>
  <label><input id="tuned" type="checkbox" onchange="filterRows()"> 仅看非默认配置 (tuned)</label>
  <label><input id="drift" type="checkbox" onchange="filterRows()"> 仅看跨节点差异 (drift)</label>
</div>
<table><thead><tr><th>组件</th><th>节点</th><th>实例</th><th>参数名</th><th>当前值</th><th>默认值</th><th>说明</th></tr></thead>
<tbody id="tb">{tbody}</tbody></table>
<script>
function filterRows() {{
  const q = document.getElementById('q').value.toLowerCase();
  const comp = document.getElementById('comp').value;
  const tuned = document.getElementById('tuned').checked;
  const drift = document.getElementById('drift').checked;
  for (const tr of document.getElementById('tb').rows) {{
    const okComp = comp === 'all' || tr.dataset.comp === comp;
    const okTuned = !tuned || tr.dataset.tuned === 'true';
    const okDrift = !drift || tr.dataset.drift === 'true';
    const okText = !q || tr.innerText.toLowerCase().includes(q);
    tr.style.display = (okComp && okTuned && okDrift && okText) ? '' : 'none';
  }}
}}
</script></body></html>'''


def render_alerts_html(snap):
    rows = []
    for item in snap['history']:
        badge = '#dc2626' if item['status'] == 'firing' else '#16a34a'
        summary = html.escape(str(item['annotations'].get('summary', '')))
        desc = html.escape(str(item['annotations'].get('description', '')))
        lbls = html.escape(json.dumps(item['labels'], ensure_ascii=False))
        ts = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(item['received_at']))
        rows.append(
            f'<tr><td>{html.escape(ts)}</td>'
            f'<td><span style="background:{badge};color:#fff;padding:2px 8px;border-radius:4px">{html.escape(item["status"])}</span></td>'
            f'<td>{html.escape(item["severity"])}</td>'
            f'<td><b>{html.escape(item["alertname"])}</b></td>'
            f'<td>{summary}<br><small style="color:#666">{desc}</small></td>'
            f'<td><code>{lbls}</code></td></tr>'
        )
    table = ''.join(rows) or '<tr><td colspan="6">暂无告警记录（Prometheus /api/v2/alerts Webhook 就绪）</td></tr>'
    return f'''<!doctype html>
<html><head><meta charset="utf-8"><title>DingoFS 5.3 Alert Receiver</title>
<style>body{{font-family:system-ui,sans-serif;margin:24px;background:#0f172a;color:#e2e8f0}}
table{{border-collapse:collapse;width:100%;background:#1e293b}}
th,td{{border:1px solid #334155;padding:8px 10px;text-align:left;vertical-align:top}}
th{{background:#0f172a}} a{{color:#38bdf8}}</style></head>
<body><h2>DingoFS 5.3 告警闭环接收台 (Alertmanager v2 Receiver)</h2>
<p>当前 Active Firing: <b>{snap['active_count']}</b> | <a href="/client-detail">按需客户端高基数排障视图</a> | <a href="/config">节点运行时配置 (/config)</a> | <a href="/api/v2/alerts">JSON (/api/v2/alerts)</a></p>
<table><thead><tr><th>接收时间</th><th>状态</th><th>级别</th><th>告警名</th><th>摘要与说明</th><th>标签</th></tr></thead>
<tbody>{table}</tbody></table></body></html>'''


def render_client_detail_html(bundle):
    sections = []
    for c in bundle['clients']:
        target = html.escape(c['target'])
        data = c['data']
        summ = data.get('summary', {})
        actors_rows = ''.join(
            f'<tr><td>{a.get("uid")}</td><td>{a.get("pid")}</td><td><b>{html.escape(str(a.get("op")))}</b></td>'
            f'<td>{a.get("count")}</td><td>{a.get("error_count")}</td><td>{a.get("bytes")}</td>'
            f'<td>{a.get("avg_ms")}</td><td>{a.get("max_ms")}</td></tr>'
            for a in sorted(data.get('actors', []), key=lambda x: x.get('count', 0), reverse=True)
        ) or '<tr><td colspan="8">暂无活跃 Actor</td></tr>'
        event_rows = ''.join(
            f'<tr><td>{time.strftime("%H:%M:%S", time.localtime(e.get("ts_ms", 0) / 1000.0))}</td>'
            f'<td>{e.get("uid")}</td><td>{e.get("pid")}</td><td>{e.get("ino")}</td>'
            f'<td>{html.escape(str(e.get("op")))}</td><td>{html.escape(str(e.get("result")))}</td>'
            f'<td><code>{html.escape(str(e.get("code")))}</code></td><td>{e.get("bytes")}</td><td>{e.get("latency_ms")}</td></tr>'
            for e in data.get('recent_events', [])[:50]
        ) or '<tr><td colspan="9">暂无慢操作或错误事件</td></tr>'
        sections.append(f'''
        <h3>Client: <code>{target}</code> (Actors: {summ.get('active_actors', 0)} / 256, Buffered Slow/Err: {summ.get('buffered_events', 0)} / 128, Total Ops: {summ.get('total_ops', 0)}, Errors: {summ.get('total_errors', 0)})</h3>
        <h4>Top Active (UID / PID / OP) Actors (On-Demand, Never In Prometheus)</h4>
        <table><thead><tr><th>UID</th><th>PID</th><th>Op</th><th>Count</th><th>Errors</th><th>Bytes</th><th>Avg ms</th><th>Max ms</th></tr></thead><tbody>{actors_rows}</tbody></table>
        <h4>Recent Slow (&gt;= {summ.get('slow_threshold_us', 5000)} us) &amp; Error Operations Ring Buffer</h4>
        <table><thead><tr><th>Time</th><th>UID</th><th>PID</th><th>Inode</th><th>Op</th><th>Result</th><th>Code</th><th>Bytes</th><th>Latency ms</th></tr></thead><tbody>{event_rows}</tbody></table>
        ''')
    body = ''.join(sections) or '<p>未发现客户端实例</p>'
    return f'''<!doctype html>
<html><head><meta charset="utf-8"><title>DingoFS 5.3 On-Demand Client Detail</title>
<style>body{{font-family:system-ui,sans-serif;margin:24px;background:#0f172a;color:#e2e8f0}}
table{{border-collapse:collapse;width:100%;margin-bottom:24px;background:#1e293b}}
th,td{{border:1px solid #334155;padding:6px 10px;text-align:left}}
th{{background:#0f172a}} a{{color:#38bdf8}}</style></head>
<body><h2>DingoFS 5.3 受控高基数客户端排障视图 (On-Demand UID/PID/Inode/Slow-Op Ring Buffer)</h2>
<p>高基数维度保存在客户端进程环形缓冲区内按需拉取，不进入 Prometheus 时序索引。 | <a href="/config">节点运行时配置 (/config)</a> | <a href="/alerts">告警接收历史</a> | <a href="/api/client-detail">JSON (/api/client-detail)</a></p>
{body}</body></html>'''


def make_server(store, fetcher, listen, config_fetcher=None):
    host, port = listen.rsplit(':', 1)
    cfg_fetcher = config_fetcher or ConfigFetcher()

    class Handler(BaseHTTPRequestHandler):
        def _send(self, code, ctype, body_bytes):
            self.send_response(code)
            self.send_header('Content-Type', ctype)
            self.send_header('Content-Length', str(len(body_bytes)))
            self.end_headers()
            self.wfile.write(body_bytes)

        def do_GET(self):
            path = self.path.split('?', 1)[0]
            if path == '/metrics':
                self._send(200, 'text/plain; version=0.0.4; charset=utf-8', store.metrics().encode('utf-8'))
            elif path in ('/api/v2/status', '/api/v1/status'):
                self._send(200, 'application/json', json.dumps({'cluster': {'status': 'ready'}}).encode('utf-8'))
            elif path in ('/api/v2/alerts', '/api/v1/alerts'):
                self._send(200, 'application/json', json.dumps(store.snapshot()).encode('utf-8'))
            elif path == '/alerts':
                self._send(200, 'text/html; charset=utf-8', render_alerts_html(store.snapshot()).encode('utf-8'))
            elif path == '/api/client-detail':
                self._send(200, 'application/json', json.dumps(fetcher.fetch_all()).encode('utf-8'))
            elif path == '/api/config':
                self._send(200, 'application/json', json.dumps(cfg_fetcher.fetch_all()).encode('utf-8'))
            elif path == '/config':
                self._send(200, 'text/html; charset=utf-8', render_config_html(cfg_fetcher.fetch_all()).encode('utf-8'))
            elif path in ('/client-detail', '/'):
                self._send(200, 'text/html; charset=utf-8', render_client_detail_html(fetcher.fetch_all()).encode('utf-8'))
            else:
                self.send_error(404)

        def do_POST(self):
            path = self.path.split('?', 1)[0]
            if path not in ('/api/v2/alerts', '/api/v1/alerts'):
                self.send_error(404)
                return
            length = int(self.headers.get('Content-Length', '0'))
            raw = self.rfile.read(length) if length > 0 else b'[]'
            try:
                payload = json.loads(raw.decode('utf-8'))
                count = store.ingest(payload)
                self._send(200, 'application/json', json.dumps({'status': 'success', 'received': count}).encode('utf-8'))
            except Exception as err:
                self._send(400, 'application/json', json.dumps({'error': str(err)}).encode('utf-8'))

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer((host, int(port)), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--listen', default='0.0.0.0:19103')
    parser.add_argument('--cluster', default='default')
    parser.add_argument('--targets-path')
    parser.add_argument('--client', action='append', default=[])
    args = parser.parse_args()

    store = AlertReceiverStore(cluster=args.cluster)
    fetcher = ClientDetailFetcher(targets_path=args.targets_path, static_clients=args.client)
    cfg_fetcher = ConfigFetcher(targets_path=args.targets_path)
    server = make_server(store, fetcher, args.listen, config_fetcher=cfg_fetcher)
    LOG.info('obs_gateway listening on %s', args.listen)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        return 0
    finally:
        server.shutdown()
        server.server_close()


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    raise SystemExit(main())
