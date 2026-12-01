"""Unit tests for DingoFS 5.3 exporters, gateway, and dashboard generator."""
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from urllib.request import Request, urlopen

MON_DIR = Path(__file__).resolve().parents[1]


def load_mod(name, filename):
    spec = importlib.util.spec_from_file_location(name, MON_DIR / filename)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


state_mod = load_mod('state_exporter', 'state_exporter.py')
gw_mod = load_mod('obs_gateway', 'obs_gateway.py')
dash_mod = load_mod('generate_dashboards', 'generate_dashboards.py')
cfg_mod = load_mod('runtime_config', 'runtime_config.py')


class Obs53Tests(unittest.TestCase):
    def test_state_exporter_inventory_quota_dirstats_and_probe(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inv = root / 'expected.json'
            inv.write_text(json.dumps([
                {'targets': ['127.0.0.1:38801'], 'labels': {'component': 'mds', 'cluster': 'c53', 'node': 'n1'}}
            ]))
            mnt = root / 'mnt'
            (mnt / 'hot').mkdir(parents=True)
            (mnt / 'hot' / 'a.bin').write_bytes(b'hello' * 100)

            def fake_runner(cmd, **kwargs):
                if cmd[1:3] == ['fs', 'list']:
                    return subprocess.CompletedProcess(cmd, 0, json.dumps({
                        'error': {'code': 0},
                        'result': {'fs_infos': [{'fs_id': 7, 'fs_name': 'obsfs', 'storage_info': {'store_type': 's3'}}]},
                    }))
                if cmd[1:4] == ['fs', 'quota', 'get']:
                    return subprocess.CompletedProcess(cmd, 0, json.dumps({
                        'error': {'code': 0},
                        'result': {'quota': {'max_bytes': 10000, 'used_bytes': 2500, 'max_inodes': 100, 'used_inodes': 5}},
                    }))
                if cmd[1:4] == ['fs', 'dirstats', 'summary']:
                    return subprocess.CompletedProcess(cmd, 0, json.dumps({
                        'error': {'code': 0},
                        'result': {'path': '/', 'length': 500, 'files': 1, 'dirs': 1,
                                   'children': [{'name': 'hot', 'length': 500, 'files': 1, 'dirs': 0}]},
                    }))
                return subprocess.CompletedProcess(cmd, 1, '{}')

            exp = state_mod.StateAndProbeExporter(
                cluster='c53', inventory_path=inv, mdsaddr='127.0.0.1:38801',
                mount_path=mnt, runner=fake_runner,
            )
            exp.refresh_once()
            text = exp.metrics()
            self.assertIn('dingofs_expected_target_info{cluster="c53",component="mds",node="n1",target="127.0.0.1:38801"} 1', text)
            self.assertIn('dingofs_fs_quota_usage_ratio{cluster="c53",fs_id="7",fs_name="obsfs"} 0.25', text)
            self.assertIn('dingofs_dir_used_bytes{cluster="c53",dir="/hot",fs_id="7",source="dirstats"} 500', text)
            self.assertIn('dingofs_probe_success{cluster="c53",fs_id="7",step="overall"} 1', text)
            self.assertFalse(list((mnt / '.dingofs_obs_probe').glob('probe_*.bin')))

    def test_obs_gateway_alert_closed_loop_and_html(self):
        store = gw_mod.AlertReceiverStore(cluster='c53')
        fetcher = gw_mod.ClientDetailFetcher()
        srv = gw_mod.make_server(store, fetcher, '127.0.0.1:0')
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)

        payload = json.dumps([{
            'labels': {'alertname': 'DingoFSProbeFailed', 'severity': 'critical'},
            'annotations': {'summary': 'probe failed'},
            'startsAt': '2026-12-01T00:00:00Z',
        }]).encode()
        req = Request(f'http://127.0.0.1:{srv.server_port}/api/v2/alerts', data=payload, method='POST')
        with urlopen(req) as resp:
            self.assertEqual(resp.status, 200)
        with urlopen(f'http://127.0.0.1:{srv.server_port}/metrics') as mresp:
            mtext = mresp.read().decode()
        self.assertIn('dingofs_alert_receiver_active_alerts{cluster="c53",severity="critical"} 1', mtext)
        self.assertIn('dingofs_alert_receiver_notifications_total{cluster="c53",alertname="DingoFSProbeFailed",severity="critical",status="firing"} 1', mtext)

    def test_dashboards_generated_without_a2_clipping(self):
        dash_mod.main()
        dash_dir = MON_DIR / 'grafana/provisioning/dashboards'
        for name in ['overview.json', 'p0-client.json', 'p0-mds.json', 'p0-cache.json',
                     'store.json', 'capacity.json', 'flow-topn.json', 'host.json', 'config.json']:
            data = json.loads((dash_dir / name).read_text())
            self.assertIn('templating', data)
            ds_vars = [v for v in data['templating']['list'] if v['name'] == 'datasource']
            self.assertEqual(ds_vars[0]['current']['value'], 'dingofs-prometheus')
        host = json.loads((dash_dir / 'host.json').read_text())
        bthread = next(p for p in host['panels'] if 'bthread' in p['title'])
        self.assertNotIn('max', bthread['fieldConfig']['defaults'])

    def test_runtime_config_parser_exporter_and_gateway_redaction(self):
        sample_flags = (
            'cache_size_mb | 128 (default:102400) | cache size in mb | /src/disk_cache.cc\n'
            'fuse_enable_direct_io (R) | true (default:false) | direct io | /src/fuse_server.cc\n'
            'vfs_memory_fs_s3_ak | SECRET_AK_123 | s3 ak | /src/client.cc\n'
            'vfs_memory_fs_s3_sk | SECRET_SK_456 | s3 sk | /src/client.cc\n'
            'admin_password | mypass | pwd | /src/auth.cc\n'
        )
        parsed = cfg_mod.parse_brpc_flags(sample_flags)
        by_key = {f['key']: f for f in parsed}
        self.assertEqual(by_key['cache_size_mb']['value'], '128')
        self.assertFalse(by_key['cache_size_mb']['is_default'])
        self.assertEqual(by_key['vfs_memory_fs_s3_ak']['value'], '[REDACTED]')
        self.assertEqual(by_key['vfs_memory_fs_s3_sk']['value'], '[REDACTED]')
        self.assertEqual(by_key['admin_password']['value'], '[REDACTED]')

        with tempfile.TemporaryDirectory() as tmp:
            tpath = Path(tmp) / 'targets.json'
            tpath.write_text(json.dumps([
                {'targets': ['10.0.0.2:38900'], 'labels': {'component': 'client', 'node': 'n1', 'cluster': 'c53'}},
            ]))
            exp = state_mod.StateAndProbeExporter(
                cluster='c53',
                targets_path=tpath,
                flags_fetcher=lambda _addr: parsed,
            )
            exp.refresh_once()
            mtext = exp.metrics()
            self.assertIn('dingofs_runtime_config_info{category="cache",cluster="c53",component="client",instance="10.0.0.2:38900",is_default="false",key="cache_size_mb",node="n1",value="128"} 1', mtext)
            self.assertNotIn('SECRET_AK_123', mtext)
            self.assertNotIn('vfs_memory_fs_s3_ak', mtext)

            store = gw_mod.AlertReceiverStore(cluster='c53')
            fetcher = gw_mod.ClientDetailFetcher()
            cfg_fetcher = gw_mod.ConfigFetcher(targets_path=tpath, flags_fetcher=lambda _addr: parsed)
            srv = gw_mod.make_server(store, fetcher, '127.0.0.1:0', config_fetcher=cfg_fetcher)
            self.addCleanup(srv.server_close)
            self.addCleanup(srv.shutdown)

            with urlopen(f'http://127.0.0.1:{srv.server_port}/api/config') as resp:
                self.assertEqual(resp.status, 200)
                payload = json.loads(resp.read().decode())
            self.assertEqual(len(payload['targets']), 1)
            api_flags = {f['key']: f['value'] for f in payload['targets'][0]['flags']}
            self.assertEqual(api_flags['vfs_memory_fs_s3_ak'], '[REDACTED]')
            self.assertNotIn('SECRET_AK_123', json.dumps(payload))

            with urlopen(f'http://127.0.0.1:{srv.server_port}/config') as hresp:
                html_text = hresp.read().decode()
            self.assertIn('cache_size_mb', html_text)
            self.assertIn('[REDACTED]', html_text)


if __name__ == '__main__':
    unittest.main()
