#!/usr/bin/env python3
"""Generate eight unified DingoFS 5.3 observability dashboards (P0-fixed + P1 + P2).

Design invariants:
- Single unified Prometheus datasource (`uid: dingofs-prometheus`).
- Ratio bounds (`min=0, max=1`) ONLY when `bounded_ratio=True`; unbounded utilization
  like bthread saturation never clips.
- Clear boundary labels: Cache Configured Capacity != Host Physical Disk != Authoritative FS Quota.
- `$cluster`, `$node`, `$fs_id`, `$instance` variables bound consistently.
- Zero high-cardinality (`uid`, `pid`, `path`, `inode`) labels in Prometheus queries;
  Client Detail link drills out to on-demand `/client-detail`.
"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SELECT = 'cluster=~"$cluster",node=~"$node",instance=~"$instance"'
DS = {'type': 'prometheus', 'uid': '$datasource'}


def raw(name, extra='', selector=SELECT):
    if selector and extra:
        return f'{name}{{{selector},{extra}}}'
    if selector:
        return f'{name}{{{selector}}}'
    if extra:
        return f'{name}{{{extra}}}'
    return name


def rate(name, extra='', selector=SELECT):
    return f'rate({raw(name, extra, selector)}[$__rate_interval])'


def hist_q(name, q, group_by='cluster', extra='', selector=SELECT):
    metric = f'{name}_bucket'
    by_labels = f'{group_by}, le' if group_by else 'le'
    return f'histogram_quantile({q}, sum by ({by_labels}) (rate({raw(metric, extra, selector)}[$__rate_interval])))'


def panel(title, expressions, unit='short', description='', kind='timeseries',
          legend='{{instance}}', bounded_ratio=None, links=None, transformations=None,
          h=9, w=12, overrides=None, options=None, thresholds=None, mappings=None,
          instant=None, legend_calcs=None):
    if isinstance(expressions, str):
        expressions = [(expressions, legend)]
    defaults = dict(unit=unit, noValue='N/A')
    if bounded_ratio is True or (bounded_ratio is None and unit == 'percentunit'):
        defaults.update(min=0, max=1)
    elif bounded_ratio is False:
        defaults.update(min=0)
    if thresholds is not None:
        defaults['thresholds'] = dict(mode='absolute', steps=thresholds)
    if mappings is not None:
        defaults['mappings'] = mappings
    if kind == 'timeseries':
        defaults['custom'] = dict(lineWidth=2, fillOpacity=15, showPoints='never', spanNulls=True)
    targets = []
    for i, (q, leg) in enumerate(expressions):
        target = dict(expr=q, refId=chr(65 + i), legendFormat=leg)
        if kind in ('table', 'nodeGraph'):
            target.update(instant=True, format='table')
        elif kind == 'barchart':
            target.update(instant=True)
        elif instant is True:
            target.update(instant=True)
        targets.append(target)
    if links:
        defaults['links'] = links
    result = dict(
        title=title,
        type=kind,
        description=description,
        datasource=DS,
        targets=targets,
        fieldConfig=dict(defaults=defaults, overrides=overrides or []),
        _row_h=h,
        _row_w=w,
    )
    if kind == 'timeseries':
        calcs = legend_calcs if legend_calcs is not None else ['lastNotNull', 'mean', 'max']
        result['options'] = dict(legend=dict(displayMode='table', placement='bottom', calcs=calcs))
    elif kind == 'table':
        result['options'] = dict(showHeader=True)
    elif kind == 'barchart':
        result['options'] = dict(orientation='horizontal', legend=dict(displayMode='list', placement='bottom'))
    if options is not None:
        result['options'] = options
    if transformations:
        result['transformations'] = transformations
    return result


def text_panel(title, content, h=8, w=8, description=''):
    return dict(
        title=title,
        type='text',
        description=description,
        options=dict(mode='markdown', content=content),
        _row_h=h,
        _row_w=w,
    )


def config_table_panel(title, component=None, expr_override=None, description='', h=10, w=24):
    expr = expr_override or (
        f'dingofs_runtime_config_info{{cluster=~"$cluster",component="{component}"}}'
        if component
        else 'dingofs_runtime_config_info{cluster=~"$cluster"}'
    )
    return panel(
        title,
        expr,
        kind='table',
        description=description,
        transformations=[{
            'id': 'organize',
            'options': {
                'excludeByName': {'Time': True, '__name__': True, 'Value': True, 'job': True, 'cluster': True},
                'indexByName': {
                    'key': 0,
                    'value': 1,
                    'is_default': 2,
                    'category': 3,
                    'component': 4,
                    'instance': 5,
                    'node': 6,
                },
            },
        }],
        h=h,
        w=w,
    )


def finish(filename, uid, title, banner_md, panels, intro_h=4):
    intro = dict(
        type='text',
        title='DingoFS 5.3 Observability Guide',
        options=dict(mode='markdown', content=banner_md),
        gridPos=dict(x=0, y=0, w=24, h=intro_h),
        id=1,
    )
    result = [intro]
    x = 0
    y = intro_h
    row_h = 0
    for idx, p in enumerate(panels):
        ph = p.pop('_row_h', 9)
        pw = p.pop('_row_w', 12)
        if x + pw > 24:
            y += row_h
            x = 0
            row_h = 0
        p.update(id=idx + 2, gridPos=dict(x=x, y=y, w=pw, h=ph))
        result.append(p)
        x += pw
        row_h = max(row_h, ph)
        if x >= 24:
            y += row_h
            x = 0
            row_h = 0
    dashboard = dict(
        uid=uid,
        title=title,
        schemaVersion=39,
        version=2,
        tags=['dingofs', 'observability', '5.3'],
        editable=True,
        refresh='15s',
        timezone='browser',
        time=dict(**{'from': 'now-1h', 'to': 'now'}),
        templating=dict(list=[
            dict(name='datasource', label='Prometheus', type='datasource', query='prometheus',
                 current=dict(selected=True, text='Prometheus', value='dingofs-prometheus')),
            dict(name='cluster', type='query', datasource=DS, query='label_values(up, cluster)',
                 refresh=1, multi=True, includeAll=True, allValue='.*'),
            dict(name='node', type='query', datasource=DS,
                 query='label_values(up{cluster=~"$cluster",node!=""}, node)',
                 refresh=1, multi=True, includeAll=True, allValue='.*'),
            dict(name='fs_id', type='query', datasource=DS,
                 query='label_values(dingofs_fs_info{cluster=~"$cluster"}, fs_id)',
                 refresh=1, multi=True, includeAll=True, allValue='.*'),
            dict(name='instance', type='query', datasource=DS,
                 query='label_values(up{cluster=~"$cluster",node=~"$node"}, instance)',
                 refresh=1, multi=True, includeAll=True, allValue='.*'),
        ]),
        panels=result,
    )
    nav = [
        ('overview', 'Overview'),
        ('client', 'Client & Write'),
        ('mds', 'MDS & Txn'),
        ('cache', 'Cache & Reactor'),
        ('store', 'Backend Store'),
        ('capacity', 'Capacity & Dirstats'),
        ('flow', 'Data Flow & TopN'),
        ('host', 'Host & Health'),
        ('config', 'Config & Drift'),
    ]
    dashboard['links'] = [
        dict(title=label, type='link', url=f'/d/dingofs-p0-{slug}', includeVars=True, keepTime=True)
        for slug, label in nav
    ]
    (ROOT / 'grafana/provisioning/dashboards' / filename).write_text(
        json.dumps(dashboard, indent=2, ensure_ascii=False) + '\n', encoding='utf-8'
    )


def main():
    c_sel = 'cluster=~"$cluster",node=~"$node"'
    fs_sel = 'cluster=~"$cluster",fs_id=~"$fs_id"'

    client_detail_link = [dict(
        title='Open On-Demand Client Detail (UID/PID/Slow-Ops)',
        url='/obs-gateway/client-detail',
        targetBlank=True,
    )]

    rw_overrides = [
        {
            'matcher': {'id': 'byName', 'options': 'read'},
            'properties': [{'id': 'color', 'value': {'mode': 'fixed', 'fixedColor': 'green'}}],
        },
        {
            'matcher': {'id': 'byName', 'options': 'write'},
            'properties': [{'id': 'color', 'value': {'mode': 'fixed', 'fixedColor': 'orange'}}],
        },
    ]

    rw_zh_overrides = [
        {
            'matcher': {'id': 'byName', 'options': '读'},
            'properties': [{'id': 'color', 'value': {'mode': 'fixed', 'fixedColor': 'green'}}],
        },
        {
            'matcher': {'id': 'byName', 'options': '写'},
            'properties': [{'id': 'color', 'value': {'mode': 'fixed', 'fixedColor': 'orange'}}],
        },
    ]

    # 1. Overview (VAST-style Single-Screen Cockpit)
    finish(
        'overview.json',
        'dingofs-p0-overview',
        'DingoFS 5.3 / 总览驾驶舱',
        '**DingoFS 5.3 集群驾驶舱** · 第一排 **3 秒结论**（容量｜性能｜健康），第二排 **读写趋势**，下钻按症状点对应视图。'
        ' | **[客户端高基数排障 (/client-detail)](http://10.220.72.100:38103/client-detail)**'
        ' | **[运行时配置 (/config)](http://10.220.72.100:38103/config)**'
        ' | **[告警闭环记录 (/alerts)](http://10.220.72.100:38103/alerts)**',
        [
            # Row 1: 7 KPI / Gauge / 红绿灯卡片 (3+4+4+4+3+3+3 = 24, h=5)
            panel(
                '配额水位',
                f'max(dingofs_fs_quota_usage_ratio{{{fs_sel}}})',
                'percentunit',
                'Authoritative FS byte quota utilization from state_exporter.',
                kind='gauge',
                h=5, w=3, instant=True,
                thresholds=[{'color': 'green', 'value': None}, {'color': 'yellow', 'value': 0.75}, {'color': 'red', 'value': 0.90}],
                options=dict(reduceOptions=dict(calcs=['lastNotNull'], fields='', values=False), showThresholdLabels=False, showThresholdMarkers=True),
                links=[dict(title='Capacity & Dirstats', url='/d/dingofs-p0-capacity')],
            ),
            panel(
                '容量已用 / 配额',
                [
                    (f'sum(dingofs_fs_used_bytes{{{fs_sel}}})', '已用'),
                    (f'sum(dingofs_fs_quota_bytes{{{fs_sel}}})', '总配额'),
                ],
                'bytes',
                'Authoritative used bytes vs configured hard quota.',
                kind='stat',
                h=5, w=4, instant=True,
                thresholds=[{'color': 'light-blue', 'value': None}],
                options=dict(colorMode='value', graphMode='none', orientation='vertical', textMode='value_and_name',
                             reduceOptions=dict(calcs=['lastNotNull'], fields='', values=False)),
                links=[dict(title='Capacity & Dirstats', url='/d/dingofs-p0-capacity')],
            ),
            panel(
                '实时读 / 写吞吐',
                [
                    (f'sum({rate("dingofs_client_io_bytes_total", "op=\"read\"")})', '读'),
                    (f'sum({rate("dingofs_client_io_bytes_total", "op=\"write\"")})', '写'),
                ],
                'Bps',
                'Live foreground read/write throughput (excluding isolated probes).',
                kind='stat',
                h=5, w=4,
                overrides=rw_zh_overrides,
                options=dict(colorMode='value', graphMode='area', orientation='vertical', textMode='value_and_name',
                             reduceOptions=dict(calcs=['lastNotNull'], fields='', values=False)),
                links=[dict(title='Client & Write Path', url='/d/dingofs-p0-client')],
            ),
            panel(
                '读 / 写 P99 延迟',
                [
                    (f'histogram_quantile(0.99, sum by (le) (rate(dingofs_client_op_latency_seconds_bucket{{{c_sel},instance=~"$instance",op="read",result="ok"}}[$__rate_interval])))', '读 P99'),
                    (f'histogram_quantile(0.99, sum by (le) (rate(dingofs_client_op_latency_seconds_bucket{{{c_sel},instance=~"$instance",op="write",result="ok"}}[$__rate_interval])))', '写 P99'),
                ],
                's',
                'Aggregated P99 client latency.',
                kind='stat',
                h=5, w=4, instant=True,
                thresholds=[{'color': 'green', 'value': None}, {'color': 'yellow', 'value': 0.05}, {'color': 'red', 'value': 0.20}],
                options=dict(colorMode='value', graphMode='none', orientation='vertical', textMode='value_and_name',
                             reduceOptions=dict(calcs=['lastNotNull'], fields='', values=False)),
                links=[dict(title='Client & Write Path', url='/d/dingofs-p0-client')],
            ),
            panel(
                '在线组件',
                f'sum by (component) (up{{cluster=~"$cluster",job="dingo_obs_metrics"}})',
                'short',
                'Live reachable targets per DingoFS component.',
                kind='stat',
                h=5, w=3, instant=True,
                legend='{{component}}',
                thresholds=[{'color': 'red', 'value': None}, {'color': 'green', 'value': 1}],
                options=dict(colorMode='value', graphMode='none', orientation='horizontal', textMode='value_and_name',
                             reduceOptions=dict(calcs=['lastNotNull'], fields='', values=False)),
                links=[dict(title='Host & Health', url='/d/dingofs-p0-host')],
            ),
            panel(
                '业务探针',
                f'min(dingofs_probe_success{{cluster=~"$cluster",step="overall"}})',
                'short',
                'End-to-end synthetic create/write/fsync/read/SHA256 probe.',
                kind='stat',
                h=5, w=3, instant=True,
                legend='探针',
                thresholds=[{'color': 'red', 'value': None}, {'color': 'green', 'value': 1}],
                mappings=[{'type': 'value', 'options': {'0': {'text': '异常', 'color': 'red'}, '1': {'text': '正常', 'color': 'green'}}}],
                options=dict(colorMode='background', graphMode='none', orientation='vertical', textMode='value',
                             reduceOptions=dict(calcs=['lastNotNull'], fields='', values=False)),
            ),
            panel(
                '活跃告警',
                f'sum(dingofs_alert_receiver_active_alerts{{cluster=~"$cluster"}}) or vector(0)',
                'short',
                'Active firing alerts currently held in obs_gateway receiver.',
                kind='stat',
                h=5, w=3, instant=True,
                legend='告警',
                thresholds=[{'color': 'green', 'value': None}, {'color': 'red', 'value': 1}],
                options=dict(colorMode='background', graphMode='none', orientation='vertical', textMode='value',
                             reduceOptions=dict(calcs=['lastNotNull'], fields='', values=False)),
                links=[dict(title='Alert Receiver UI', url='http://10.220.72.100:38103/alerts', targetBlank=True)],
            ),

            # Row 2: 3 等分读写趋势图 (w=8 x 3, h=9)
            panel('读写带宽趋势 (Read vs Write)', [
                (f'sum by (cluster) ({rate("dingofs_client_io_bytes_total", "op=\"read\"")})', 'read'),
                (f'sum by (cluster) ({rate("dingofs_client_io_bytes_total", "op=\"write\"")})', 'write'),
            ], 'Bps', 'Successful user VFS bytes excluding isolated probes.', h=9, w=8, overrides=rw_overrides, legend_calcs=['lastNotNull', 'max']),
            panel('读写与关键操作 IOPS', f'sum by (op) ({rate("dingofs_client_op_total", "op=~\"read|write|lookup|fsync\",result=\"ok\"")})', 'ops', 'Foreground VFS operation rate by key operation.', legend='{{op}}', h=9, w=8, legend_calcs=['lastNotNull', 'max']),
            panel('读写延迟趋势 (P50 / P99)', [
                (hist_q('dingofs_client_op_latency_seconds', 0.50, 'op', 'op=~"read|write",result="ok"'), '{{op}} P50'),
                (hist_q('dingofs_client_op_latency_seconds', 0.99, 'op', 'op=~"read|write",result="ok"'), '{{op}} P99'),
            ], 's', 'True aggregatable PromQL histogram quantiles across clients.', h=9, w=8, legend_calcs=['lastNotNull', 'max']),

            # Row 3: 下钻分析与排障导航 (w=8 x 3, h=9)
            panel('读流量去向 (本地缓存 / 远端缓存 / 回源)', f'sum by (selected_tier) ({rate("dingofs_cache_read_decisions_total", "role=\"client\",result=\"ok\"")})', 'ops', legend='{{selected_tier}}', h=9, w=8, legend_calcs=['lastNotNull', 'max']),
            panel('热点目录容量排行 (dirstats)', f'topk(10, max by (dir, source) (dingofs_dir_used_bytes{{{fs_sel}}}))', 'bytes', kind='barchart', legend='{{dir}} ({{source}})', h=9, w=8),
            text_panel(
                '遇到问题点这里（按症状下钻）',
                '### 故障 / 排查直达入口\n'
                '- **写变慢 / 卡顿** → [Client & 四段写路径](/d/dingofs-p0-client?var-cluster=obs-53-demo)（写缓存 / 上传 / MDS / fsync）\n'
                '- **读命中低 / 回源** → [Cache & Reactor](/d/dingofs-p0-cache?var-cluster=obs-53-demo) 与 [Backend Store](/d/dingofs-p0-store?var-cluster=obs-53-demo)\n'
                '- **查谁在跑流量** → [Data Flow & TopN](/d/dingofs-p0-flow?var-cluster=obs-53-demo) ｜ [按需 PID/UID 慢操作](http://10.220.72.100:38103/client-detail)\n'
                '- **元数据或事务冲突** → [MDS & Metastore](/d/dingofs-p0-mds?var-cluster=obs-53-demo)\n'
                '- **对比参数 / 漂移** → [Config & Drift](/d/dingofs-p0-config?var-cluster=obs-53-demo) ｜ [全量配置浏览器](http://10.220.72.100:38103/config)\n'
                '- **告警闭环记录** → [Alertmanager 接收台](http://10.220.72.100:38103/alerts)',
                h=9, w=8,
            ),

            # Row 4: 能力边界与目标完整性
            panel('能力边界声明 (Unsupported 项显式公开)', f'dingofs_capability_info{{cluster=~"$cluster"}}', kind='table', description='Unsupported single-node hardware/SDK counters are declared explicitly instead of faking zeros.',
                  transformations=[{'id': 'organize', 'options': {'excludeByName': {'Time': True, '__name__': True, 'Value': True, 'job': True, 'cluster': True}, 'indexByName': {'capability': 0, 'status': 1, 'component': 2, 'exported_component': 3, 'instance': 4, 'node': 5}}}],
                  h=7, w=12),
            panel('期望目标缺失检查 (有告警即需关注)', f'dingofs:expected_target_missing{{cluster=~"$cluster"}}', kind='table', h=7, w=12),
        ],
        intro_h=3,
    )

    # 2. Client & 4-Stage Write Path
    finish(
        'p0-client.json',
        'dingofs-p0-client',
        'DingoFS 5.3 / Client & Write Path',
        '**客户端 VFS、读写吞吐与四段写路径**。所有 28 类 VFS 操作均基于最终 Status 自动判定成功/失败，彻底消除提前 return 漏记失败问题；'
        '合成业务探针（`.dingofs_obs_probe`）已单独分流，不污染用户延迟和错误率；底部附关键运行时参数表。',
        [
            panel('Client User Throughput (Read vs Write)', [
                (f'sum by (cluster) ({rate("dingofs_client_io_bytes_total", "op=\"read\"")})', 'read'),
                (f'sum by (cluster) ({rate("dingofs_client_io_bytes_total", "op=\"write\"")})', 'write'),
            ], 'Bps', 'Successful user VFS bytes excluding isolated probes.', overrides=rw_overrides),
            panel('User VFS Operations QPS by Op & Result', f'sum by (op, result) ({rate("dingofs_client_op_total")})', 'ops', legend='{{op}} [{{result}}]', links=client_detail_link),
            panel('User VFS Error Rate by Error Code', f'sum by (op, code) ({rate("dingofs_client_op_errors_total")})', 'ops', 'Bounded error enum (ENAMETOOLONG / ENOENT / EIO etc.), capturing all early returns.', legend='{{op}} {{code}}'),
            panel('User VFS Latency P50 / P95 / P99 (Read / Write / Lookup)', [
                (hist_q('dingofs_client_op_latency_seconds', 0.99, 'op', 'op=~"read|write|lookup|getattr|create|fsync",result="ok"'), '{{op}} P99'),
                (hist_q('dingofs_client_op_latency_seconds', 0.50, 'op', 'op=~"read|write|lookup",result="ok"'), '{{op}} P50'),
            ], 's'),
            panel('User Read / Write IO Size P50 / P90', [
                (hist_q('dingofs_client_io_size_bytes', 0.50, 'op', 'op=~"read|write"'), '{{op}} P50'),
                (hist_q('dingofs_client_io_size_bytes', 0.90, 'op', 'op=~"read|write"'), '{{op}} P90'),
            ], 'bytes'),
            panel('4-Stage Write Path Latency P99 (User -> Upload -> Meta -> Fsync)', hist_q('dingofs_client_write_stage_duration_seconds', 0.99, 'stage', 'result="ok"'), 's', 'Separates user buffer write, object upload, MDS slice commit, and fsync barrier.'),
            panel('4-Stage Write Completion Rate', f'sum by (stage, result) ({rate("dingofs_client_write_stage_total")})', 'ops', legend='{{stage}} [{{result}}]'),
            panel('Client Buffered Dirty Write Bytes', raw('dingofs_client_dirty_bytes'), 'bytes', 'Current WriteMemPool dirty/used bytes across client writers.'),
            panel('Oldest Inflight Upload Age (by Generation)', raw('dingofs_client_oldest_upload_age_seconds'), 's', 'Tagged by process generation to stay immune to hot-upgrade handovers.', legend='{{instance}} gen={{generation}}'),
            panel('Isolated Synthetic Probe Operations', f'sum by (op, result) ({rate("dingofs_client_probe_op_total")})', 'ops', 'Synthetic probes excluded from user counters.', legend='probe {{op}} [{{result}}]'),
            panel('Background Warmup / Compaction / Handover Tasks', [
                (rate('dingofs_warmup_tasks_total'), '{{instance}} warmup {{result}}'),
                (rate('dingofs_compaction_tasks_total'), '{{instance}} compact {{result}}'),
                (rate('dingofs_handover_events_total'), '{{instance}} handover {{stage}} {{result}}'),
            ], 'ops'),
            panel('Read / Write Pressure & Legacy Inflight', [
                (raw('dingofs_fuse_op_all_inflight_num'), '{{instance}} inflight'),
                (rate('vfs_write_pressure_event_num'), '{{instance}} write_pressure/s'),
                (rate('vfs_read_backpressure_num'), '{{instance}} read_backpressure/s'),
            ]),
            config_table_panel('dingo-client Runtime Config (Key Flags)', component='client', description='Curated non-secret operational flags from client /flags. Full flags at obs_gateway /config.'),
        ],
    )

    # 3. MDS & Metastore
    finish(
        'p0-mds.json',
        'dingofs-p0-mds',
        'DingoFS 5.3 / MDS & Metastore',
        '**MDS 73 方法业务语义、按 FS 热路径归因与三层事务指标**。区分正常业务不存在（`expected_err`，如 Lookup/GetAttr `ENOT_FOUND`）'
        '与真正异常（`error`），并拆出队列等待与底层 KV 事务冲突耗时。',
        [
            panel('MDS All-Method Business RPC QPS by Result', f'sum by (result) ({rate("dingofs_mds_rpc_total")})', 'ops', legend='{{result}}'),
            panel('MDS Top RPC Methods QPS', f'topk(10, sum by (method) ({rate("dingofs_mds_rpc_total")}))', 'ops', legend='{{method}}'),
            panel('MDS RPC Error Breakdown (Code)', f'sum by (method, code) ({rate("dingofs_mds_rpc_errors_total")})', 'ops', legend='{{method}} {{code}}'),
            panel('MDS Queue Wait P99 vs Execution P99', [
                (hist_q('dingofs_mds_rpc_queue_wait_seconds', 0.99, 'cluster'), 'Queue Wait P99'),
                (hist_q('dingofs_mds_rpc_duration_seconds', 0.99, 'cluster', 'result="ok"'), 'Total RPC P99'),
            ], 's'),
            panel('Per-FS MDS Hot-Path Ops by FS & Group', f'sum by (fs_id, op_group) ({rate("dingofs_mds_fs_op_total")})', 'ops', 'P1 per-filesystem hot-path attribution by bounded op group.', legend='fs={{fs_id}} {{op_group}}'),
            panel('Per-FS MDS Cumulative Execution Time Rate', f'sum by (fs_id, op_group) ({rate("dingofs_mds_fs_op_duration_us_total")}) / 1e6', 's', 'CPU/IO execution seconds per second spent per FS op group.', legend='fs={{fs_id}} {{op_group}}'),
            panel('Metastore Transaction Attempts & Conflicts', [
                (f'sum by (engine, result) ({rate("dingofs_metastore_txn_attempts_total")})', '{{engine}} txn {{result}}'),
                (f'sum by (engine) ({rate("dingofs_metastore_txn_conflicts_total")})', '{{engine}} conflict'),
            ], 'ops'),
            panel('Metastore Transaction Commit Latency P50 / P99', [
                (hist_q('dingofs_metastore_txn_duration_seconds', 0.50, 'engine'), '{{engine}} P50'),
                (hist_q('dingofs_metastore_txn_duration_seconds', 0.99, 'engine'), '{{engine}} P99'),
            ], 's'),
            panel('MDS Metadata Caches (Inode / Partition / Chunk)', f'rate({{__name__=~"dingofs_[0-9]+_(inode|partition|chunk)_cache_(hit|miss)_count",{SELECT}}}[$__rate_interval])', 'ops', legend='fs={{fs_id}} {{cache}} {{event}}'),
            panel('MDS WorkerSet Pending & Resident Memory', [
                (f'{{__name__=~"dingo_worker_set_.*pending.*",{SELECT}}}', '{{instance}} {{__name__}}'),
            ]),
        ],
    )

    # 4. Cache & Reactor
    finish(
        'p0-cache.json',
        'dingofs-p0-cache',
        'DingoFS 5.3 / Cache & Reactor',
        '**分级缓存唯一最终读来源、提交限流排队、熔断器状态与 Reactor Shard 健康**。'
        '严格按 `role="client"` 与 `role="cache"` 拆分，避免客户端内嵌 BlockCache 与远端缓存节点重复计数。',
        [
            panel('Client Embedded BlockCache Final Read Decisions', f'sum by (traffic, selected_tier, result) ({rate("dingofs_cache_read_decisions_total", "role=\"client\"")})', 'ops', 'Unique decision per TierCache::Get call on client side.', legend='{{traffic}} -> {{selected_tier}} [{{result}}]'),
            panel('Remote Cache Server Read Decisions', f'sum by (traffic, selected_tier, result) ({rate("dingofs_cache_read_decisions_total", "role=\"cache\"")})', 'ops', 'Cache node servicing role separated strictly from client role.', legend='cache -> {{selected_tier}} [{{result}}]'),
            panel('BlockCache Submit Throttle Wait P50 / P99', [
                (hist_q('dingofs_cache_submit_wait_seconds', 0.50, 'instance'), '{{instance}} P50'),
                (hist_q('dingofs_cache_submit_wait_seconds', 0.99, 'instance'), '{{instance}} P99'),
            ], 's'),
            panel('BlockCache Admission Rejections & Circuit Trips', [
                (f'sum by (instance, reason) ({rate("dingofs_cache_admission_rejected_total")})', '{{instance}} reject={{reason}}'),
                (f'sum by (instance) ({rate("dingofs_cache_circuit_trips_total")})', '{{instance}} circuit_trips'),
            ], 'ops'),
            panel('Remote Circuit Breaker Node States', raw('dingofs_cache_circuit_nodes'), 'short', legend='{{instance}} {{state}}'),
            panel('Cache Disk Health States (A5 Fixed 4-Label Join)', raw('dingofs_cache_health_state'), 'short', 'Joined on (cluster, job, instance, disk) to eliminate duplicate normal/unknown states.', legend='{{instance}} disk={{disk}} {{state}}'),
            panel('Reactor Per-Shard Idle Rate (1 = 100% idle)', rate('dingofs_cache_reactor_idle_seconds_total'), 'percentunit', 'Owner-written relaxed atomic idle counters collected non-blockingly.', legend='{{instance}} shard={{shard}}', bounded_ratio=True),
            panel('Reactor Per-Shard Sleeps & Pending Tasks', [
                (rate('dingofs_cache_reactor_sleeps_total'), '{{instance}} shard={{shard}} sleeps/s'),
                (raw('dingofs_cache_reactor_pending_tasks'), '{{instance}} shard={{shard}} pending'),
            ]),
            panel('Local Disk Cache Used Bytes & Full Flags', f'{{__name__=~"dingofs_disk_cache_[0-9]+_used_bytes",{SELECT}}}', 'bytes', legend='{{instance}} {{__name__}}'),
            panel('Remote Cache Conditional Hit Ratio', f'{rate("dingofs_remote_cache_hit_count")} / clamp_min({rate("dingofs_remote_cache_hit_count")} + {rate("dingofs_remote_cache_miss_count")}, 1e-6)', 'percentunit', 'Conditional remote cache hit ratio during remote lookups.'),
            config_table_panel('dingo-cache Runtime Config (Key Flags)', component='cache', description='Curated non-secret operational flags from cache /flags. Full flags at obs_gateway /config.'),
        ],
    )

    # 5. Backend Store & Retries
    finish(
        'store.json',
        'dingofs-p0-store',
        'DingoFS 5.3 / Backend Store & Retries',
        '**后端存储逻辑完成 vs 重试尝试分离归因**。`ObjectStorage` 重试计入 `retry_layer="app"` 而不计入业务带宽；'
        '底层 `BlockAccesserImpl::Range` 仅按实际成功读到字节记入吞吐。AWS SDK 内部 wire retries 显式声明 `unsupported`。',
        [
            panel('Store Logical Requests vs Individual Attempts', [
                (f'sum by (op, result) ({rate("dingofs_store_logical_requests_total")})', 'logical {{op}} [{{result}}]'),
                (f'sum by (op, result) ({rate("dingofs_store_attempts_total")})', 'attempt {{op}} [{{result}}]'),
            ], 'ops'),
            panel('App-Layer Store Retries (Excluded from Bandwidth)', f'sum by (op, reason) ({rate("dingofs_store_retries_total")})', 'ops', legend='{{op}} {{reason}}'),
            panel('Backend Attempt Actual Bytes Throughput (A3 Fixed)', f'sum by (op, result) ({rate("dingofs_store_attempt_bytes_total")})', 'Bps', legend='{{op}} [{{result}}]'),
            panel('Backend Attempt Latency P50 / P99', [
                (hist_q('dingofs_store_attempt_duration_seconds', 0.50, 'op', 'result="ok"'), '{{op}} P50'),
                (hist_q('dingofs_store_attempt_duration_seconds', 0.99, 'op', 'result="ok"'), '{{op}} P99'),
            ], 's'),
            panel('Backend Store Errors by Bounded Status Code', f'sum by (op, code) ({rate("dingofs_store_errors_total")})', 'ops', legend='{{op}} {{code}}'),
            panel('Inflight Store Sync + Async Requests', [
                (raw('block_put_async_num') + ' + ' + raw('block_put_sync_num'), '{{instance}} PUT inflight'),
                (raw('block_get_async_num') + ' + ' + raw('block_get_sync_num'), '{{instance}} GET inflight'),
            ]),
        ],
    )

    # 6. Capacity, Quota & P2 Dirstats
    finish(
        'capacity.json',
        'dingofs-p0-capacity',
        'DingoFS 5.3 / Capacity, Quota & Dirstats',
        '**容量与配额全景 [P1+P2]（A2 口径澄清）**。严格区分四层空间：'
        '(1) 单一权威 FS 逻辑用量与配额；(2) 基于 `dirstats` / 有界目录汇总的热点目录容量分布 [P2]；'
        '(3) BlockCache 配置配额上限（Configured Cache Quota）；(4) 宿主机物理磁盘空间。',
        [
            panel('Authoritative FS Byte Quota vs Used (Single Source)', [
                (f'max by (fs_id, fs_name) (dingofs_fs_used_bytes{{{fs_sel}}})', '{{fs_name}} used'),
                (f'max by (fs_id, fs_name) (dingofs_fs_quota_bytes{{{fs_sel}}})', '{{fs_name}} quota'),
            ], 'bytes'),
            panel('Authoritative FS Quota Utilization Ratio', f'max by (fs_id, fs_name) (dingofs_fs_quota_usage_ratio{{{fs_sel}}})', 'percentunit', legend='{{fs_name}} (fs={{fs_id}})'),
            panel('Authoritative FS Quota & Inodes Table', f'dingofs_fs_used_inodes{{{fs_sel}}}', kind='table', description='Authoritative snapshot from state_exporter.'),
            panel('Top Directory Capacity [P2 dirstats / walk]', f'topk(15, max by (dir, source) (dingofs_dir_used_bytes{{{fs_sel}}}))', 'bytes', kind='barchart', legend='{{dir}} ({{source}})'),
            panel('Tracked Directories Detail Table [P2]', f'dingofs_dir_used_bytes{{{fs_sel}}}', 'bytes', kind='table'),
            panel('Configured Cache Tier Quota (Not Physical Disk)', f'{{__name__=~"dingofs_disk_cache_[0-9]+_capacity",{SELECT}}}', 'bytes', 'Configured cache_size_mb quota ceiling per shard.', legend='{{instance}} {{__name__}}'),
            panel('Host Physical Filesystem Available vs Total', [
                (f'node_filesystem_avail_bytes{{{c_sel},job="dingofs-node",fstype!~"tmpfs|overlay|squashfs|nsfs"}}', '{{node}} {{mountpoint}} avail'),
                (f'node_filesystem_size_bytes{{{c_sel},job="dingofs-node",fstype!~"tmpfs|overlay|squashfs|nsfs"}}', '{{node}} {{mountpoint}} total'),
            ], 'bytes'),
        ],
    )

    # 7. P2 Measured Data Flow, Top Actors & On-Demand Troubleshooting
    flow_node_expr = (
        f'label_replace(label_replace(sum by (dst_tier) (rate(dingofs_flow_bytes_total{{{c_sel}}}[$__rate_interval])), '
        f'"id", "$1", "dst_tier", "(.+)"), "title", "$1", "dst_tier", "(.+)")'
    )
    flow_edge_expr = (
        f'label_replace(label_replace(label_replace(label_replace('
        f'sum by (src_component, dst_tier, traffic, direction) (rate(dingofs_flow_bytes_total{{{c_sel}}}[$__rate_interval])), '
        f'"id", "$1->$2-$3-$4", "src_component", "(.+)"), "source", "$1", "src_component", "(.+)"), '
        f'"target", "$1", "dst_tier", "(.+)"), "mainstat", "$1", "traffic", "(.+)")'
    )
    finish(
        'flow-topn.json',
        'dingofs-p0-flow',
        'DingoFS 5.3 / Data Flow, Top Actors & Troubleshooting',
        '**实测数据流拓扑、Top Actors 与按需排障 [P2]**。使用客户端单侧实时归因统计 Client → Local Cache / Remote Cache / Object Store 真实字节流量，'
        '零双计数；高基数 UID / PID / Inode / 慢操作明细保留在客户端内存环形缓冲区内，通过下方按钮按需拉取，绝不污染 Prometheus。'
        ' | **[打开客户端按需明细 (UID/PID/Slow-Ops)](http://10.220.72.100:38103/client-detail)** | **[查看告警闭环记录](http://10.220.72.100:38103/alerts)**',
        [
            panel('Measured Data Flow Graph (Client -> Tier)', [
                (f'label_replace(label_replace(sum by (src_component) (rate(dingofs_flow_bytes_total{{{c_sel}}}[$__rate_interval])), "id", "$1", "src_component", "(.+)"), "title", "DingoFS Client", "src_component", "(.+)") or on(id) {flow_node_expr}', 'node'),
                (flow_edge_expr, 'edge'),
            ], 'Bps', 'Native Grafana Node Graph from single-side measured flow rates.', kind='nodeGraph', h=11),
            panel('Measured Data Flow Table (Bytes/s by Tier & Direction)', f'sum by (src_component, dst_tier, traffic, direction) (rate(dingofs_flow_bytes_total{{{c_sel}}}[$__rate_interval]))', 'Bps', kind='table', h=11),
            panel('Data Flow Rate Over Time (Single-Side Measured)', f'sum by (dst_tier, direction) (rate(dingofs_flow_bytes_total{{{c_sel}}}[$__rate_interval]))', 'Bps', legend='{{direction}} -> {{dst_tier}}'),
            panel('Data Flow IOPS Over Time', f'sum by (dst_tier, direction) (rate(dingofs_flow_ops_total{{{c_sel}}}[$__rate_interval]))', 'ops', legend='{{direction}} -> {{dst_tier}}'),
            panel('Top Actors: Client Instances by IO Bytes/s', f'topk(10, sum by (cluster, node, instance, fs_id) ({rate("dingofs_client_io_bytes_total")}))', 'Bps', kind='barchart', legend='{{node}} {{instance}} (fs={{fs_id}})', links=client_detail_link),
            panel('Top Actors: MDS Hot-Path Op Groups by FS', f'topk(10, sum by (fs_id, op_group) ({rate("dingofs_mds_fs_op_total")}))', 'ops', kind='barchart', legend='fs={{fs_id}} {{op_group}}'),
            panel('On-Demand High-Cardinality Buffer Status (UID/PID/Inode)', [
                (raw('dingofs_client_detail_active_actors'), '{{instance}} active_actors'),
                (raw('dingofs_client_detail_buffered_events'), '{{instance}} buffered_events'),
            ], 'short', 'Click panel link to inspect live UID/PID/Inode/Slow-Ops via obs_gateway.', links=client_detail_link),
            panel('Client Slow Operations Observed Rate', rate('dingofs_client_detail_slow_ops_count'), 'ops', links=client_detail_link),
        ],
    )

    # 8. Host, Runtime & Collection Health
    finish(
        'host.json',
        'dingofs-p0-host',
        'DingoFS 5.3 / Host, Runtime & Health',
        '**宿主机资源、运行时饱和度与采集/告警自监控（A1/A2 修复）**。`bthread worker utilization` 不再做 `max=1` 强行截断，超过 100% 时清晰暴露；'
        '期望目标清单由独立 `state_exporter` 发布，发现器停摆时仍会触发 `DingoFSExpectedTargetMissing`。',
        [
            panel('Host CPU Utilization ($node)', f'1 - avg by (cluster, node) (rate(node_cpu_seconds_total{{{c_sel},mode="idle"}}[$__rate_interval]))', 'percentunit', legend='{{node}}'),
            panel('Host Available Memory ($node)', f'node_memory_MemAvailable_bytes{{{c_sel}}}', 'bytes', legend='{{node}}'),
            panel('Process Resident Memory', raw('process_memory_resident'), 'bytes'),
            panel('Process CPU Usage (Cores)', raw('process_cpu_usage'), 'short'),
            panel('bthread Worker Utilization (Unbounded - A2 Fixed)', raw('bthread_worker_usage') + ' / ' + raw('bthread_worker_count'), 'percentunit', 'Unbounded ratio: values >1.0 indicate worker queue oversubscription (never clipped at 100%).', bounded_ratio=False),
            panel('Discovery Freshness & Retained Stale Targets', [
                (f'time() - dingofs_discovery_last_success_timestamp_seconds{{cluster=~"$cluster"}}', '{{component}} age_s'),
                (f'dingofs_discovery_retained_targets{{cluster=~"$cluster"}}', '{{component}} retained_targets'),
            ], 's'),
            panel('State Exporter & Alert Receiver Self-Health', [
                (f'dingofs_state_exporter_scrape_success{{cluster=~"$cluster"}}', 'exporter {{collector}}'),
                (f'dingofs_alert_receiver_up{{cluster=~"$cluster"}}', 'alert_receiver_up'),
            ], 'bool'),
            panel('Alert Notifications Received Total Rate', f'sum by (alertname, severity, status) (rate(dingofs_alert_receiver_notifications_total{{cluster=~"$cluster"}}[$__rate_interval]))', 'ops', legend='{{alertname}} [{{severity}}/{{status}}]'),
            panel('Scrape Duration & Scraped Samples', [
                (raw('scrape_duration_seconds'), '{{job}} {{instance}} dur_s'),
            ], 's'),
        ],
    )

    # 9. Runtime Config & Drift
    finish(
        'config.json',
        'dingofs-p0-config',
        'DingoFS 5.3 / Runtime Config & Drift',
        '**运行时关键参数与跨节点漂移检查**。白名单高价值参数定期采集自 `client / cache / mds` 的 `/flags?console=1`，'
        '所有 AK / SK / secret / token / password 已强制过滤或脱敏，无需登录服务器即可直接对比。'
        ' | **[打开全量可搜索配置浏览器 (/config)](http://10.220.72.100:38103/config)**',
        [
            config_table_panel(
                'Cross-Node Config Drift Detector',
                expr_override='count by (cluster, component, key) (count by (cluster, component, key, value) (dingofs_runtime_config_info{cluster=~"$cluster"})) > 1',
                description='Shows any parameter whose active value differs across nodes of the same component.',
            ),
            config_table_panel(
                'Non-Default Tuned Parameters (All Components)',
                expr_override='dingofs_runtime_config_info{cluster=~"$cluster",is_default="false"}',
                description='All whitelisted flags explicitly overridden away from their compiled default.',
            ),
            config_table_panel('dingo-client Core Runtime Configuration', component='client'),
            config_table_panel('dingo-cache Core Runtime Configuration', component='cache'),
            config_table_panel('dingo-mds Core Runtime Configuration', component='mds'),
        ],
    )


if __name__ == '__main__':
    main()
