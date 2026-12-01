#!/usr/bin/env python3
"""Independent DingoFS 5.3 control-plane state, capacity, dirstats & synthetic probe exporter.

Publishes:
- Authoritative expected target inventory (independent of discovery target_json.py)
- Single authoritative filesystem info, quota & usage (never summed across MDS replicas)
- Bounded directory capacity metrics via `dingo fs dirstats summary` or bounded mount walk
- Isolated synthetic business read/write/fsync/verify probe metrics under `.dingofs_obs_probe`
"""
import argparse
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import math
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import runtime_config  # noqa: E402
import target_json  # noqa: E402

LOG = logging.getLogger('dingofs.state_exporter')
PROBE_DIR_NAME = '.dingofs_obs_probe'
MAX_TRACKED_DIRS = 50


def prom_line(name, labels, value):
    if labels:
        label_str = ','.join(
            f'{k}={json.dumps(str(v), ensure_ascii=False)}'
            for k, v in sorted(labels.items())
        )
        return f'{name}{{{label_str}}} {value}'
    return f'{name} {value}'


def run_cli_json(tool, args, mdsaddr=None, timeout=8, runner=subprocess.run):
    cmd = [tool, *args, '--format=json']
    if mdsaddr:
        cmd.append(f'--mdsaddr={mdsaddr}')
    proc = runner(cmd, capture_output=True, text=True, timeout=timeout, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f'cli exit {proc.returncode}: {proc.stderr.strip()}')
    data = json.loads(proc.stdout)
    if not isinstance(data, dict):
        raise ValueError('cli output is not an object')
    err = data.get('error', {})
    if isinstance(err, dict) and err.get('code', 0) != 0:
        raise RuntimeError(f'cli error {err}')
    return data.get('result')


def first_num(mapping, *keys, default=0):
    if not isinstance(mapping, dict):
        return default
    for k in keys:
        val = mapping.get(k)
        if val is not None and not isinstance(val, bool):
            try:
                num = float(val)
                if math.isfinite(num):
                    return num
            except (TypeError, ValueError):
                pass
    return default


def extract_fs_rows(result):
    if not isinstance(result, dict):
        return []
    rows = result.get('fs_infos') or result.get('fsInfos') or []
    return rows if isinstance(rows, list) else []


def extract_dir_nodes(node, prefix='', out=None, limit=MAX_TRACKED_DIRS):
    if out is None:
        out = []
    if not isinstance(node, dict) or len(out) >= limit:
        return out
    raw_name = node.get('path') or node.get('name') or prefix or '/'
    path_str = '/' + raw_name.strip('/') if raw_name != '/' else '/'
    if PROBE_DIR_NAME not in path_str:
        out.append({
            'dir': path_str,
            'bytes': int(first_num(node, 'length', 'used_bytes', 'bytes', default=0)),
            'files': int(first_num(node, 'files', 'file_count', default=0)),
            'subdirs': int(first_num(node, 'dirs', 'subdirs', 'dir_count', default=0)),
        })
    for child in node.get('children') or []:
        if len(out) >= limit:
            break
        if isinstance(child, dict):
            cname = str(child.get('name') or child.get('path') or '').strip('/')
            if cname == '...' or not cname:
                continue
            child_path = f'{path_str.rstrip("/")}/{cname}' if path_str != '/' else f'/{cname}'
            child_copy = dict(child)
            if 'path' not in child_copy:
                child_copy['path'] = child_path
            extract_dir_nodes(child_copy, child_path, out, limit)
    return out


def bounded_walk_dirs(mount_path, tracked_dirs):
    root = Path(mount_path)
    if not root.exists():
        return []
    results = []
    seen = set()
    for rel in tracked_dirs[:MAX_TRACKED_DIRS]:
        norm = '/' + rel.strip('/') if rel.strip('/') else '/'
        if norm in seen or PROBE_DIR_NAME in norm:
            continue
        seen.add(norm)
        target = root if norm == '/' else root / norm.lstrip('/')
        if not target.exists() or not target.is_dir():
            continue
        total_bytes = 0
        file_count = 0
        subdir_count = 0
        for current, dirs, files in os.walk(target):
            dirs[:] = [d for d in dirs if d != PROBE_DIR_NAME]
            subdir_count += len(dirs)
            for fname in files:
                file_count += 1
                try:
                    total_bytes += (Path(current) / fname).stat().st_size
                except OSError:
                    pass
        results.append({
            'dir': norm,
            'bytes': total_bytes,
            'files': file_count,
            'subdirs': subdir_count,
        })
    return results


class StateAndProbeExporter:
    def __init__(self, cluster='default', inventory_path=None, targets_path=None, mdsaddr=None,
                 mount_path=None, fs_id='1', dirstats_dirs='/,/hot,/warm,/cold,/writes',
                 tool='dingo', runner=subprocess.run, probe_bytes=65536, flags_fetcher=None):
        self.cluster = cluster
        self.inventory_path = Path(inventory_path) if inventory_path else None
        self.targets_path = Path(targets_path) if targets_path else None
        self.mdsaddr = mdsaddr
        self.mount_path = Path(mount_path) if mount_path else None
        self.default_fs_id = str(fs_id)
        self.dirstats_dirs = [d.strip() for d in dirstats_dirs.split(',') if d.strip()][:MAX_TRACKED_DIRS]
        self.tool = tool
        self.runner = runner
        self.probe_bytes = probe_bytes
        self.flags_fetcher = flags_fetcher or runtime_config.fetch_target_flags

        self.lock = threading.Lock()
        self.expected = []
        self.fs_metrics = []
        self.dir_metrics = []
        self.config_rows = []
        self.collector_ok = {'inventory': 0, 'fs_quota': 0, 'dirstats': 0, 'probe': 0, 'runtime_config': 0}
        self.probe_steps = {'create': 0, 'write_fsync': 0, 'read_verify': 0, 'cleanup': 0, 'overall': 0}
        self.probe_durations = {k: 0.0 for k in self.probe_steps}
        self.probe_last_success_ts = 0.0
        self.active_fs_id = self.default_fs_id

    def refresh_inventory(self):
        if self.inventory_path is None:
            with self.lock:
                self.expected = []
                self.collector_ok['inventory'] = 1
            return
        try:
            raw = json.loads(self.inventory_path.read_text(encoding='utf-8'))
            groups = target_json.validate_groups(raw, self.cluster, expected=True)
            with self.lock:
                self.expected = groups
                self.collector_ok['inventory'] = 1
        except Exception as err:
            LOG.warning('failed to load expected inventory %s: %s', self.inventory_path, err)
            with self.lock:
                self.collector_ok['inventory'] = 0

    def refresh_fs_and_dirstats(self):
        fs_entries = []
        dir_entries = []
        fs_ok = False
        dir_ok = False
        try:
            list_res = run_cli_json(self.tool, ['fs', 'list'], self.mdsaddr, runner=self.runner)
            rows = extract_fs_rows(list_res)
            usage_by_id = {}
            try:
                usage_res = run_cli_json(self.tool, ['fs', 'usage'], self.mdsaddr, runner=self.runner)
                if isinstance(usage_res, list):
                    for row in usage_res:
                        if isinstance(row, dict):
                            fid = str(row.get('fsid') or row.get('fs_id') or '')
                            if fid:
                                usage_by_id[fid] = row
            except Exception as err:
                LOG.debug('fs usage query fallback: %s', err)

            for row in rows:
                fid = str(int(first_num(row, 'fs_id', 'fsId', default=0)))
                if fid == '0':
                    continue
                fname = str(row.get('fs_name') or row.get('fsName') or f'fs_{fid}')
                sinfo = row.get('storage_info') or row.get('storageInfo') or {}
                stype = str(sinfo.get('store_type') or sinfo.get('storeType') or row.get('fs_type') or 'unknown')

                used_bytes = 0.0
                quota_bytes = 0.0
                used_inodes = 0.0
                quota_inodes = 0.0

                try:
                    qres = run_cli_json(
                        self.tool, ['fs', 'quota', 'get', f'--fsid={fid}', '--path=/'],
                        self.mdsaddr, runner=self.runner,
                    )
                    qobj = (qres.get('quota') if isinstance(qres, dict) else None) or {}
                    quota_bytes = first_num(qobj, 'max_bytes', 'maxBytes', default=0)
                    used_bytes = first_num(qobj, 'used_bytes', 'usedBytes', default=0)
                    quota_inodes = first_num(qobj, 'max_inodes', 'maxInodes', default=0)
                    used_inodes = first_num(qobj, 'used_inodes', 'usedInodes', default=0)
                except Exception as err:
                    LOG.debug('fs quota get failed for fs %s: %s', fid, err)

                urow = usage_by_id.get(fid, {})
                if used_bytes <= 0:
                    used_bytes = first_num(urow, 'used', 'used_bytes', default=0)
                if used_inodes <= 0:
                    used_inodes = first_num(urow, 'inodes', 'inodes_iused', 'used_inodes', default=0)

                fs_entries.append({
                    'fs_id': fid,
                    'fs_name': fname,
                    'storage_type': stype,
                    'used_bytes': used_bytes,
                    'quota_bytes': quota_bytes,
                    'used_inodes': used_inodes,
                    'quota_inodes': quota_inodes,
                    'usage_ratio': (used_bytes / quota_bytes) if quota_bytes > 0 else 0.0,
                })

                # Try dirstats summary first, then mount walk
                try:
                    dres = run_cli_json(
                        self.tool,
                        ['fs', 'dirstats', 'summary', f'--fsid={fid}', '--path=/', '--depth=2', '--entries=20'],
                        self.mdsaddr, runner=self.runner,
                    )
                    nodes = extract_dir_nodes(dres)
                    for item in nodes:
                        item['fs_id'] = fid
                        item['source'] = 'dirstats'
                        dir_entries.append(item)
                    if nodes:
                        dir_ok = True
                except Exception as err:
                    LOG.debug('dirstats summary fallback for fs %s: %s', fid, err)

            fs_ok = True
        except Exception as err:
            LOG.warning('fs metadata refresh failed: %s', err)

        active_fid = fs_entries[0]['fs_id'] if fs_entries else self.default_fs_id
        if not dir_entries and self.mount_path is not None:
            walked = bounded_walk_dirs(self.mount_path, self.dirstats_dirs)
            for item in walked:
                item['fs_id'] = active_fid
                item['source'] = 'walk'
                dir_entries.append(item)
            dir_ok = len(walked) > 0 or self.mount_path.exists()

        with self.lock:
            self.fs_metrics = fs_entries
            self.dir_metrics = dir_entries
            self.active_fs_id = active_fid
            self.collector_ok['fs_quota'] = int(fs_ok)
            self.collector_ok['dirstats'] = int(dir_ok)

    def run_probe(self):
        if self.mount_path is None:
            with self.lock:
                self.collector_ok['probe'] = 1
            return

        probe_dir = self.mount_path / PROBE_DIR_NAME
        steps = {k: 0 for k in self.probe_steps}
        durs = {k: 0.0 for k in self.probe_steps}
        overall_start = time.monotonic()
        target_file = probe_dir / f'probe_{os.getpid()}_{int(time.time() * 1000)}.bin'
        pattern = (b'DINGOFS-5.3-SYNTHETIC-SLI-PROBE-' * ((self.probe_bytes // 32) + 1))[:self.probe_bytes]
        expected_hash = hashlib.sha256(pattern).hexdigest()

        try:
            probe_dir.mkdir(parents=True, exist_ok=True)
            t0 = time.monotonic()
            fd = os.open(target_file, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
            steps['create'] = 1
            durs['create'] = time.monotonic() - t0

            t1 = time.monotonic()
            try:
                view = memoryview(pattern)
                sent = 0
                while sent < len(pattern):
                    sent += os.write(fd, view[sent:])
                os.fsync(fd)
                steps['write_fsync'] = 1
            finally:
                os.close(fd)
            durs['write_fsync'] = time.monotonic() - t1

            t2 = time.monotonic()
            read_bytes = target_file.read_bytes()
            if len(read_bytes) != len(pattern) or hashlib.sha256(read_bytes).hexdigest() != expected_hash:
                raise RuntimeError('probe checksum mismatch')
            steps['read_verify'] = 1
            durs['read_verify'] = time.monotonic() - t2

            t3 = time.monotonic()
            target_file.unlink()
            steps['cleanup'] = 1
            durs['cleanup'] = time.monotonic() - t3

            steps['overall'] = 1
        except Exception as err:
            LOG.warning('synthetic business probe failed: %s', err)
            try:
                if target_file.exists():
                    target_file.unlink()
            except OSError:
                pass
        durs['overall'] = time.monotonic() - overall_start

        with self.lock:
            self.probe_steps = steps
            self.probe_durations = durs
            self.collector_ok['probe'] = 1
            if steps['overall'] == 1:
                self.probe_last_success_ts = time.time()

    def refresh_runtime_config(self):
        if self.targets_path is None:
            with self.lock:
                self.config_rows = []
                self.collector_ok['runtime_config'] = 1
            return
        rows = []
        all_ok = True
        try:
            entries = runtime_config.load_targets_for_config(self.targets_path)
        except Exception as err:
            LOG.warning('failed to read targets for runtime config %s: %s', self.targets_path, err)
            with self.lock:
                self.collector_ok['runtime_config'] = 0
            return
        for entry in entries:
            try:
                parsed = self.flags_fetcher(entry['target'])
                for item in runtime_config.filter_whitelisted_flags(entry['component'], parsed):
                    rows.append({
                        'component': entry['component'],
                        'node': entry['node'],
                        'instance': entry['target'],
                        'category': item['category'],
                        'key': item['key'],
                        'value': item['value'],
                        'is_default': 'true' if item['is_default'] else 'false',
                    })
            except Exception as err:
                all_ok = False
                LOG.warning('failed fetching /flags from %s (%s): %s', entry['target'], entry['component'], err)
        with self.lock:
            self.config_rows = rows
            self.collector_ok['runtime_config'] = 1 if (all_ok and (bool(rows) or not entries)) else 0

    def refresh_once(self):
        self.refresh_inventory()
        self.refresh_fs_and_dirstats()
        self.run_probe()
        self.refresh_runtime_config()

    def metrics(self):
        lines = []

        def header(name, help_text, kind):
            lines.append(f'# HELP {name} {help_text}')
            lines.append(f'# TYPE {name} {kind}')

        with self.lock:
            expected = list(self.expected)
            fs_rows = list(self.fs_metrics)
            dir_rows = list(self.dir_metrics)
            cfg_rows = list(self.config_rows)
            coll_ok = dict(self.collector_ok)
            p_steps = dict(self.probe_steps)
            p_durs = dict(self.probe_durations)
            p_ts = self.probe_last_success_ts
            fid = self.active_fs_id

        header('dingofs_expected_target_info', 'Authoritative operator expected target inventory independent of discovery.', 'gauge')
        for g in expected:
            lbls = {k: v for k, v in g['labels'].items() if k != 'job'}
            lbls['target'] = g['targets'][0]
            lines.append(prom_line('dingofs_expected_target_info', lbls, 1))

        header('dingofs_state_exporter_scrape_success', 'State/probe exporter internal collector health.', 'gauge')
        for cname, val in sorted(coll_ok.items()):
            lines.append(prom_line('dingofs_state_exporter_scrape_success', {'cluster': self.cluster, 'collector': cname}, val))

        if fs_rows:
            header('dingofs_fs_info', 'Authoritative filesystem identity and storage backend metadata.', 'gauge')
            for r in fs_rows:
                lines.append(prom_line('dingofs_fs_info', {'cluster': self.cluster, 'fs_id': r['fs_id'], 'fs_name': r['fs_name'], 'storage_type': r['storage_type']}, 1))

            for metric, help_txt, key in [
                ('dingofs_fs_used_bytes', 'Authoritative filesystem used bytes.', 'used_bytes'),
                ('dingofs_fs_quota_bytes', 'Authoritative filesystem hard quota bytes (0 if unset).', 'quota_bytes'),
                ('dingofs_fs_used_inodes', 'Authoritative filesystem used inode count.', 'used_inodes'),
                ('dingofs_fs_quota_inodes', 'Authoritative filesystem inode quota (0 if unset).', 'quota_inodes'),
                ('dingofs_fs_quota_usage_ratio', 'Authoritative filesystem byte quota utilization ratio (0..1+).', 'usage_ratio'),
            ]:
                header(metric, help_txt, 'gauge')
                for r in fs_rows:
                    lines.append(prom_line(metric, {'cluster': self.cluster, 'fs_id': r['fs_id'], 'fs_name': r['fs_name']}, r[key]))

        if dir_rows:
            for metric, help_txt, key in [
                ('dingofs_dir_used_bytes', 'Tracked directory bytes usage from dirstats/bounded walk.', 'bytes'),
                ('dingofs_dir_files', 'Tracked directory file count.', 'files'),
                ('dingofs_dir_subdirs', 'Tracked directory subdirectory count.', 'subdirs'),
            ]:
                header(metric, help_txt, 'gauge')
                for r in dir_rows:
                    lines.append(prom_line(metric, {'cluster': self.cluster, 'fs_id': r['fs_id'], 'dir': r['dir'], 'source': r['source']}, r[key]))

        header('dingofs_probe_success', 'Synthetic end-to-end business create/write/fsync/read/verify SLI probe result.', 'gauge')
        for step, ok_val in sorted(p_steps.items()):
            lines.append(prom_line('dingofs_probe_success', {'cluster': self.cluster, 'fs_id': fid, 'step': step}, ok_val))

        header('dingofs_probe_duration_seconds', 'Synthetic end-to-end probe duration per step in seconds.', 'gauge')
        for step, dur_val in sorted(p_durs.items()):
            lines.append(prom_line('dingofs_probe_duration_seconds', {'cluster': self.cluster, 'fs_id': fid, 'step': step}, f'{dur_val:.6f}'))

        if cfg_rows:
            header('dingofs_runtime_config_info', 'Whitelisted non-secret runtime bRPC configuration flags across client/cache/mds targets.', 'gauge')
            for r in cfg_rows:
                lines.append(prom_line('dingofs_runtime_config_info', {
                    'cluster': self.cluster,
                    'component': r['component'],
                    'node': r['node'],
                    'instance': r['instance'],
                    'category': r['category'],
                    'key': r['key'],
                    'value': r['value'],
                    'is_default': r['is_default'],
                }, 1))

        header('dingofs_probe_last_success_timestamp_seconds', 'Unix timestamp of last successful synthetic business probe.', 'gauge')
        lines.append(prom_line('dingofs_probe_last_success_timestamp_seconds', {'cluster': self.cluster, 'fs_id': fid}, f'{p_ts:.3f}'))

        return '\n'.join(lines) + '\n'


def serve(exporter, listen):
    host, port = listen.rsplit(':', 1)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != '/metrics':
                self.send_error(404)
                return
            body = exporter.metrics().encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', 'text/plain; version=0.0.4; charset=utf-8')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer((host, int(port)), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--listen', default='127.0.0.1:19102')
    parser.add_argument('--cluster', default='default')
    parser.add_argument('--inventory-path')
    parser.add_argument('--targets-path')
    parser.add_argument('--mdsaddr')
    parser.add_argument('--mount-path')
    parser.add_argument('--fs-id', default='1')
    parser.add_argument('--dirstats-dirs', default='/,/hot,/warm,/cold,/writes')
    parser.add_argument('--interval', type=float, default=30.0)
    parser.add_argument('--tool', default='dingo')
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()

    exporter = StateAndProbeExporter(
        cluster=args.cluster,
        inventory_path=args.inventory_path,
        targets_path=args.targets_path,
        mdsaddr=args.mdsaddr,
        mount_path=args.mount_path,
        fs_id=args.fs_id,
        dirstats_dirs=args.dirstats_dirs,
        tool=args.tool,
    )
    exporter.refresh_once()
    if args.once:
        print(exporter.metrics(), end='')
        return 0

    server = serve(exporter, args.listen)
    try:
        while True:
            time.sleep(args.interval)
            exporter.refresh_once()
    except KeyboardInterrupt:
        return 0
    finally:
        server.shutdown()
        server.server_close()


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    raise SystemExit(main())
