#!/usr/bin/env python3
"""Shared bRPC /flags runtime configuration parser, whitelist filter, and secret redactor.

Enforces two safety boundaries:
1. Secret keys (AK/SK/secret/token/password/credential/auth) are redacted to `[REDACTED]`
   for on-demand HTML/JSON API (`/config`) and strictly omitted from Prometheus metrics.
2. Prometheus `dingofs_runtime_config_info` exports only a curated low-cardinality whitelist
   of operational client / cache / mds flags (~20 per component).
"""
import json
from pathlib import Path
import re
import urllib.request

SECRET_KEY_RE = re.compile(
    r'(^|_)(ak|sk|secret|token|password|passwd|credential|auth|private|cert_key|access_key|secret_key)(_|$)',
    re.IGNORECASE,
)

# Curated high-value operational flags per component -> category.
CONFIG_WHITELIST = {
    'client': {
        'mds_addrs': 'cluster',
        'cache_group': 'cache',
        'cache_store': 'cache',
        'cache_dir': 'cache',
        'cache_size_mb': 'cache',
        'cache_eviction': 'cache',
        'cache_expire_s': 'cache',
        'shards': 'runtime',
        'cpuset': 'runtime',
        'use_rdma': 'transport',
        'fuse_enable_direct_io': 'fuse',
        'fuse_max_threads': 'fuse',
        'fuse_use_clone_fd': 'fuse',
        'fuse_enable_keep_cache': 'fuse',
        'fuse_enable_readdir_cache': 'fuse',
        'vfs_write_buffer_total_mb': 'write',
        'vfs_write_buffer_page_size': 'write',
        'vfs_read_buffer_total_mb': 'read',
        'vfs_flush_thread': 'write',
        'vfs_read_executor_thread': 'read',
        'vfs_prefetch_blocks': 'read',
        'vfs_prefetch_threads': 'read',
        'vfs_data_writeback': 'write',
        'vfs_meta_rpc_timeout_ms': 'meta',
        'vfs_meta_use_rdma': 'meta',
        'vfs_probe_name_prefix': 'observability',
    },
    'cache': {
        'listen_ip': 'network',
        'listen_port': 'network',
        'group_name': 'cluster',
        'group_weight': 'cluster',
        'mds_addrs': 'cluster',
        'cache_dir': 'cache',
        'cache_size_mb': 'cache',
        'cache_eviction': 'cache',
        'cache_expire_s': 'cache',
        'shards': 'runtime',
        'cpuset': 'runtime',
        'use_rdma': 'transport',
        'bind_all': 'network',
        'disk_state_check_duration_ms': 'disk_health',
        'disk_state_normal2unstable_error_num': 'disk_health',
        'disk_state_unstable2down_s': 'disk_health',
        'circuit_breaker_short_window_error_percent': 'circuit_breaker',
        'circuit_breaker_long_window_error_percent': 'circuit_breaker',
        'circuit_breaker_max_isolation_duration_ms': 'circuit_breaker',
    },
    'mds': {
        'mds_storage_engine': 'storage',
        'mds_gc_worker_num': 'gc',
        'mds_gc_trash_enable': 'gc',
        'mds_gc_filesession_enable': 'gc',
        'mds_quota_worker_num': 'quota',
        'mds_dir_stat_worker_num': 'dirstats',
        'mds_clean_expire_s': 'cache',
        'mds_clean_threshold_count': 'cache',
        'mds_prefetch_chunk_num': 'read',
        'mds_heartbeat_client_offline_period_ms': 'heartbeat',
        'mds_heartbeat_mds_offline_period_time_ms': 'heartbeat',
        'mds_partition_inflight_controller_enable': 'concurrency',
        'mds_inode_fresh_time_s': 'cache',
    },
}

_DEFAULT_SUFFIX_RE = re.compile(r'^(.*?)\s*\(default:(.*)\)\s*$')


def is_secret_key(name):
    return bool(SECRET_KEY_RE.search(str(name or '')))


def _truncate(text, limit=180):
    s = str(text or '')
    return s if len(s) <= limit else s[: limit - 3] + '...'


def parse_brpc_flags(text):
    """Parse `brpc /flags?console=1` pipe-delimited output into structured dicts."""
    flags = []
    for raw_line in str(text or '').splitlines():
        line = raw_line.strip()
        if not line or line.startswith('---') or line.startswith('Use ?'):
            continue
        parts = [p.strip() for p in line.split('|', 3)]
        if len(parts) < 2:
            continue
        raw_name = parts[0]
        if raw_name.lower() in ('flag', 'name') and 'value' in parts[1].lower():
            continue
        reloadable = False
        key = raw_name
        if key.endswith('(R)'):
            reloadable = True
            key = key[:-3].strip()
        if not key or ' ' in key:
            continue

        raw_val = parts[1]
        m = _DEFAULT_SUFFIX_RE.match(raw_val)
        if m:
            value = m.group(1).strip()
            default = m.group(2).strip()
            is_default = (value == default)
        else:
            value = raw_val
            default = raw_val
            is_default = True

        desc = parts[2] if len(parts) > 2 else ''
        redacted = is_secret_key(key)
        if redacted:
            value = '[REDACTED]'
            default = '[REDACTED]'

        flags.append({
            'key': key,
            'value': _truncate(value),
            'default': _truncate(default),
            'is_default': is_default,
            'reloadable': reloadable,
            'description': _truncate(desc, 220),
            'redacted': redacted,
        })
    return flags


def filter_whitelisted_flags(component, parsed_flags):
    """Return bounded, secret-free whitelisted flags annotated with category."""
    wl = CONFIG_WHITELIST.get(str(component or ''), {})
    out = []
    for item in parsed_flags:
        key = item.get('key', '')
        if item.get('redacted') or is_secret_key(key):
            continue
        if key not in wl:
            continue
        out.append({
            'category': wl[key],
            'key': key,
            'value': str(item.get('value', '')),
            'is_default': bool(item.get('is_default', True)),
        })
    return out


def load_targets_for_config(targets_path, static_targets=None):
    """Read component/node/instance entries for client, cache, and mds from targets.json."""
    entries = []
    seen = set()
    for item in (static_targets or []):
        addr = str(item.get('target', ''))
        if addr and addr not in seen:
            seen.add(addr)
            entries.append({
                'target': addr,
                'component': str(item.get('component', 'unknown')),
                'node': str(item.get('node', addr.split(':')[0])),
                'fs_id': str(item.get('fs_id', '')),
            })

    if targets_path:
        path = Path(targets_path)
        if path.exists():
            groups = json.loads(path.read_text(encoding='utf-8'))
            for g in groups:
                if not isinstance(g, dict):
                    continue
                labels = g.get('labels') or {}
                comp = str(labels.get('component') or '')
                if comp not in ('client', 'cache', 'mds'):
                    continue
                node = str(labels.get('node') or '')
                fs_id = str(labels.get('fs_id') or '')
                for addr in g.get('targets') or []:
                    addr = str(addr)
                    if addr and addr not in seen:
                        seen.add(addr)
                        entries.append({
                            'target': addr,
                            'component': comp,
                            'node': node or addr.split(':')[0],
                            'fs_id': fs_id,
                        })
    return entries


def fetch_target_flags(addr, timeout=3, opener=urllib.request.urlopen):
    url = f'http://{addr}/flags?console=1'
    with opener(url, timeout=timeout) as resp:
        text = resp.read().decode('utf-8', 'replace')
    return parse_brpc_flags(text)
