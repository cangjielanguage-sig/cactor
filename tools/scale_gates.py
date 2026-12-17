#!/usr/bin/env python3
"""S1–S5 规模验收门槛校验器（证据校验，拒绝缩小规模/合成证据冒充通过）。

计划 §7 / 20261212 §11.2 规定 S1–S5 需要真实部署证据（独立运行时 R、在线端点 E、运行时长、
控制流量、成功率、分区/重连指标等）。本脚本不声称任何规模已通过；它提供：
  --status            打印 S1–S5 当前验收状态（无证据则 NOT VERIFIED）
  --verify <level> <evidence.json>
                      严格校验证据文件；任一必需字段缺失、数值不达标、或证据含 synthetic /
                      非 deployment 标记 / 重复身份时退出码 1 并列出原因
  --self-test         用内存构造的样例验证校验器确实拒绝缩小规模、短时长、重复身份、合成节点

证据 JSON 约定（顶层）：
  level: "S1".."S5"
  evidence_kind: "deployment"（其它值拒绝）
  synthetic: false
  duration_hours: number
  runtimes_count: int；distinct_runtime_ids_sha256: 64-hex；runtimes_duplicate_count: 0
  nodes: [{host, is_physical_host, process_count, process_proof}]（process_proof 非空）
  endpoints_count: int；distinct_endpoint_ids_sha256: 64-hex；endpoints_duplicate_count: 0；
  endpoints_expired_lease_excluded: int；endpoints_auth_challenge_verified: bool
  按级别另需对应指标（见 GATES 定义）。
"""
import hashlib
import json
import re
import sys

HEX64 = re.compile(r'^[0-9a-f]{64}$')

GATES = {
    'S1': {'runtimes': 1000, 'endpoints': 10000, 'hours': 24.0,
           'required_bools': ['continuous_backlog_absent', 'reassembly_memory_returned'],
           'max_control_bytes_per_node_per_sec': 2048.0},
    'S2': {'runtimes': 10000, 'endpoints': 100000, 'hours': 24.0, 'min_domains': 10,
           'required_bools': ['reconnect_10pct_tested'],
           'min_success_rate': 0.999, 'max_intra_domain_p99_ms': 50.0,
           'inter_domain_formula': True},
    'S3': {'runtimes': 100000, 'endpoints': 1000000, 'hours': 72.0, 'min_regions': 3,
           'required_bools': ['watermark_verified'],
           'max_control_bytes_per_node_per_sec': 2048.0, 'max_stale_epoch_writes': 0},
    'S4': {'runtimes': 1000000, 'endpoints': 10000000, 'hours': 72.0,
           'required_bools': ['reconnect_10pct_within_60s_tested', 'recovered_99pct_within_5min_tested']},
    'S5': {'runtimes': 10000000, 'hours': 168.0,
           'required_bools': ['all_confirmed_strong_writes_verifiable', 'cost_report_complete',
                              's2_s4_reverified']},
}


def validate(level, ev):
    """返回问题列表；空列表表示证据满足该级别门槛。"""
    problems = []
    if level not in GATES:
        return ['未知级别 %s' % level]
    g = GATES[level]
    if not isinstance(ev, dict):
        return ['证据不是 JSON 对象']
    if ev.get('level') != level:
        problems.append('证据 level 必须等于 %s（实际 %r）' % (level, ev.get('level')))
    if ev.get('evidence_kind') != 'deployment':
        problems.append('evidence_kind 必须是 deployment（实际 %r）' % ev.get('evidence_kind'))
    if ev.get('synthetic') is not False:
        problems.append('synthetic 必须显式为 false（禁止合成/模拟节点充当规模证据）')
    duration = ev.get('duration_hours')
    if not isinstance(duration, (int, float)) or isinstance(duration, bool) or duration < g['hours']:
        problems.append('duration_hours 不足：需要 >= %s 小时，实际 %r' % (g['hours'], duration))
    # 运行时
    rc = ev.get('runtimes_count')
    if not isinstance(rc, int) or isinstance(rc, bool) or rc < g['runtimes']:
        problems.append('runtimes_count 不足：需要 >= %d，实际 %r' % (g['runtimes'], rc))
    if not HEX64.match(str(ev.get('distinct_runtime_ids_sha256', ''))):
        problems.append('distinct_runtime_ids_sha256 必须是 64 位小写十六进制')
    if ev.get('runtimes_duplicate_count') != 0:
        problems.append('runtimes_duplicate_count 必须为 0（身份唯一）')
    nodes = ev.get('nodes')
    if not isinstance(nodes, list) or not nodes:
        problems.append('nodes 必须是至少 1 个节点的清单')
    else:
        total_procs = 0
        seen_hosts = set()
        for i, node in enumerate(nodes):
            if not isinstance(node, dict):
                problems.append('nodes[%d] 不是对象' % i)
                continue
            if node.get('is_physical_host') is not True:
                problems.append('nodes[%d] 未标记 is_physical_host=true（进程/容器不能冒充物理机）' % i)
            host = node.get('host')
            if not isinstance(host, str) or not host:
                problems.append('nodes[%d] 缺少 host' % i)
            elif host in seen_hosts:
                problems.append('nodes 中物理主机重复：%s' % host)
            else:
                seen_hosts.add(host)
            pc = node.get('process_count')
            if not isinstance(pc, int) or isinstance(pc, bool) or pc <= 0:
                problems.append('nodes[%d] process_count 必须为正整数' % i)
            else:
                total_procs += pc
            if not isinstance(node.get('process_proof'), str) or not node.get('process_proof'):
                problems.append('nodes[%d] 缺少 process_proof（逐进程启动证明）' % i)
        if isinstance(rc, int) and total_procs < rc:
            problems.append('各节点 process_count 之和 %d 小于 runtimes_count %d' % (total_procs, rc))
    # 在线端点
    if 'endpoints' in g:
        ec = ev.get('endpoints_count')
        if not isinstance(ec, int) or isinstance(ec, bool) or ec < g['endpoints']:
            problems.append('endpoints_count 不足：需要 >= %d，实际 %r' % (g['endpoints'], ec))
        if not HEX64.match(str(ev.get('distinct_endpoint_ids_sha256', ''))):
            problems.append('distinct_endpoint_ids_sha256 必须是 64 位小写十六进制')
        if ev.get('endpoints_duplicate_count') != 0:
            problems.append('endpoints_duplicate_count 必须为 0（按 PeerId 去重，重连/多连接不重复计数）')
        if not isinstance(ev.get('endpoints_expired_lease_excluded'), int) or \
                ev.get('endpoints_expired_lease_excluded', 0) < 0:
            problems.append('endpoints_expired_lease_excluded 必须是非负整数')
        if ev.get('endpoints_auth_challenge_verified') is not True:
            problems.append('endpoints_auth_challenge_verified 必须为 true（完成认证且能响应挑战）')
    for b in g.get('required_bools', []):
        if ev.get(b) is not True:
            problems.append('%s 必须为 true' % b)
    if 'max_control_bytes_per_node_per_sec' in g:
        v = ev.get('control_bytes_per_node_per_sec')
        if not isinstance(v, (int, float)) or isinstance(v, bool) or v > g['max_control_bytes_per_node_per_sec']:
            problems.append('control_bytes_per_node_per_sec 超出：需要 <= %s，实际 %r' %
                            (g['max_control_bytes_per_node_per_sec'], v))
    if 'min_domains' in g:
        d = ev.get('domains')
        if not isinstance(d, int) or isinstance(d, bool) or d < g['min_domains']:
            problems.append('domains 不足：需要 >= %d，实际 %r' % (g['min_domains'], d))
    if 'min_success_rate' in g:
        sr = ev.get('success_rate')
        if not isinstance(sr, (int, float)) or isinstance(sr, bool) or sr < g['min_success_rate']:
            problems.append('success_rate 不足：需要 >= %s，实际 %r' % (g['min_success_rate'], sr))
    if 'max_intra_domain_p99_ms' in g:
        p = ev.get('intra_domain_p99_ms')
        if not isinstance(p, (int, float)) or isinstance(p, bool) or p > g['max_intra_domain_p99_ms']:
            problems.append('intra_domain_p99_ms 超出：需要 <= %s，实际 %r' %
                            (g['max_intra_domain_p99_ms'], p))
    if 'inter_domain_formula' in g:
        rtt = ev.get('inter_domain_rtt_ms')
        p99 = ev.get('inter_domain_p99_ms')
        if not isinstance(rtt, (int, float)) or isinstance(rtt, bool) or rtt <= 0:
            problems.append('inter_domain_rtt_ms 必须为正数（实测网络 RTT）')
        elif not isinstance(p99, (int, float)) or isinstance(p99, bool) or p99 > rtt * 2 + 100:
            problems.append('inter_domain_p99_ms 超出：需要 <= RTT*2+100 = %s，实际 %r' %
                            (rtt * 2 + 100, p99))
    if 'min_regions' in g:
        rg = ev.get('regions')
        if not isinstance(rg, int) or isinstance(rg, bool) or rg < g['min_regions']:
            problems.append('regions 不足：需要 >= %d，实际 %r' % (g['min_regions'], rg))
    if 'max_stale_epoch_writes' in g:
        se = ev.get('stale_epoch_writes')
        if not isinstance(se, int) or isinstance(se, bool) or se != g['max_stale_epoch_writes']:
            problems.append('stale_epoch_writes 必须为 %d（分区无旧代成功写），实际 %r' %
                            (g['max_stale_epoch_writes'], se))
    return problems


def make_base(level='S1'):
    ev = {
        'level': level, 'evidence_kind': 'deployment', 'synthetic': False,
        'duration_hours': GATES[level]['hours'],
        'runtimes_count': GATES[level]['runtimes'],
        'distinct_runtime_ids_sha256': hashlib.sha256(b'runtimes').hexdigest(),
        'runtimes_duplicate_count': 0,
        'nodes': [{'host': 'host-01', 'is_physical_host': True,
                   'process_count': GATES[level]['runtimes'],
                   'process_proof': 'pids: 100..'}],
        'endpoints_count': GATES[level].get('endpoints', 0),
        'distinct_endpoint_ids_sha256': hashlib.sha256(b'endpoints').hexdigest(),
        'endpoints_duplicate_count': 0,
        'endpoints_expired_lease_excluded': 0,
        'endpoints_auth_challenge_verified': True,
    }
    for b in GATES[level].get('required_bools', []):
        ev[b] = True
    if level == 'S1':
        ev['control_bytes_per_node_per_sec'] = 1500.0
    if level == 'S2':
        ev['domains'] = 10
        ev['success_rate'] = 0.9995
        ev['intra_domain_p99_ms'] = 30.0
        ev['inter_domain_rtt_ms'] = 10.0
        ev['inter_domain_p99_ms'] = 115.0
    if level == 'S3':
        ev['regions'] = 3
        ev['control_bytes_per_node_per_sec'] = 1200.0
        ev['stale_epoch_writes'] = 0
    return ev


def self_test():
    failures = []
    checked = [0]
    # 合法样例通过
    for level in GATES:
        ev = make_base(level)
        if level == 'S4':
            ev['endpoints_count'] = GATES[level]['endpoints']
        if level == 'S5':
            ev.pop('endpoints_count', None)
            ev.pop('distinct_endpoint_ids_sha256', None)
            ev.pop('endpoints_duplicate_count', None)
            ev.pop('endpoints_expired_lease_excluded', None)
            ev.pop('endpoints_auth_challenge_verified', None)
        problems = validate(level, ev)
        if problems:
            failures.append('%s 合法样例被误拒：%s' % (level, problems))
    def expect_reject(level, mutate, fragment):
        checked[0] += 1
        ev = make_base(level)
        if level == 'S5':
            for k in ('endpoints_count', 'distinct_endpoint_ids_sha256', 'endpoints_duplicate_count',
                      'endpoints_expired_lease_excluded', 'endpoints_auth_challenge_verified'):
                ev.pop(k, None)
        mutate(ev)
        problems = validate(level, ev)
        if not problems or not any(fragment in p for p in problems):
            failures.append('%s 未被拒绝（期望片段「%s」），实际：%s' % (level, fragment, problems))
    # 缩小规模
    expect_reject('S1', lambda e: e.update(runtimes_count=30, nodes=[{
        'host': 'host-01', 'is_physical_host': True, 'process_count': 30, 'process_proof': 'pids'}]), 'runtimes_count 不足')
    expect_reject('S2', lambda e: e.update(endpoints_count=1000), 'endpoints_count 不足')
    expect_reject('S3', lambda e: e.update(duration_hours=1.0), 'duration_hours 不足')
    expect_reject('S4', lambda e: e.update(runtimes_count=10000), 'runtimes_count 不足')
    expect_reject('S5', lambda e: e.update(runtimes_count=100000), 'runtimes_count 不足')
    # 合成 / 模拟 / 容器冒充物理机
    expect_reject('S1', lambda e: e.update(synthetic=True), 'synthetic')
    expect_reject('S1', lambda e: e.update(evidence_kind='shadow'), 'evidence_kind')
    expect_reject('S1', lambda e: e['nodes'][0].update(is_physical_host=False), 'is_physical_host')
    expect_reject('S1', lambda e: e['nodes'][0].update(process_proof=''), 'process_proof')
    # 重复身份 / 过期租期 / 未认证
    expect_reject('S1', lambda e: e.update(runtimes_duplicate_count=1), 'runtimes_duplicate_count')
    expect_reject('S1', lambda e: e.update(endpoints_duplicate_count=2), 'endpoints_duplicate_count')
    expect_reject('S1', lambda e: e.update(endpoints_auth_challenge_verified=False), 'auth_challenge_verified')
    expect_reject('S1', lambda e: e.update(distinct_endpoint_ids_sha256='short'), 'distinct_endpoint_ids_sha256')
    # S1/S3 控制流量；S2 成功率/时延；S3 旧代写；级别人为互换
    expect_reject('S1', lambda e: e.update(control_bytes_per_node_per_sec=4096.0), 'control_bytes_per_node_per_sec')
    expect_reject('S2', lambda e: e.update(success_rate=0.99), 'success_rate')
    expect_reject('S2', lambda e: e.update(intra_domain_p99_ms=120.0), 'intra_domain_p99_ms')
    expect_reject('S2', lambda e: e.update(inter_domain_p99_ms=500.0), 'inter_domain_p99_ms')
    expect_reject('S2', lambda e: e.update(domains=2), 'domains 不足')
    expect_reject('S3', lambda e: e.update(stale_epoch_writes=1), 'stale_epoch_writes')
    expect_reject('S3', lambda e: e.update(regions=1), 'regions 不足')
    expect_reject('S1', lambda e: e.update(level='S2'), 'level 必须等于 S1')
    # 本轮补齐的边界负例：进程公约数、摘要格式、过期计数、连接/水位/各级必选布尔
    expect_reject('S1', lambda e: e['nodes'][0].update(process_count=1), 'process_count 之和')
    expect_reject('S1', lambda e: e.update(distinct_runtime_ids_sha256='xyz'), 'distinct_runtime_ids_sha256')
    expect_reject('S1', lambda e: e.update(endpoints_expired_lease_excluded=-1),
                  'endpoints_expired_lease_excluded')
    expect_reject('S1', lambda e: e['nodes'].append(None), '不是对象')
    expect_reject('S2', lambda e: e.update(reconnect_10pct_tested=False), 'reconnect_10pct_tested')
    expect_reject('S2', lambda e: e.update(inter_domain_rtt_ms=0), 'inter_domain_rtt_ms')
    expect_reject('S3', lambda e: e.update(watermark_verified=False), 'watermark_verified')
    expect_reject('S4', lambda e: e.update(reconnect_10pct_within_60s_tested=False),
                  'reconnect_10pct_within_60s_tested')
    expect_reject('S4', lambda e: e.update(recovered_99pct_within_5min_tested=False),
                  'recovered_99pct_within_5min_tested')
    expect_reject('S5', lambda e: e.update(all_confirmed_strong_writes_verifiable=False),
                  'all_confirmed_strong_writes_verifiable')
    expect_reject('S5', lambda e: e.update(cost_report_complete=False), 'cost_report_complete')
    expect_reject('S5', lambda e: e.update(s2_s4_reverified=False), 's2_s4_reverified')
    if failures:
        print('SELF-TEST FAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    print('SELF-TEST PASS: S1–S5 门槛校验器拒绝缩小规模/短时长/合成/重复身份/冒充物理机/指标不达标/级别互换（%d 类负例 + %d 类合法样例）'
          % (checked[0], len(GATES)))
    return 0


def main():
    if len(sys.argv) >= 2 and sys.argv[1] == '--self-test':
        return self_test()
    if len(sys.argv) >= 2 and sys.argv[1] == '--status':
        print('S1 NOT VERIFIED（无多机部署证据）')
        print('S2 NOT VERIFIED（无多域部署证据）')
        print('S3 NOT VERIFIED（无 72 小时多区部署证据）')
        print('S4 NOT VERIFIED（无 100 万 R / 1000 万 E 证据）')
        print('S5 NOT VERIFIED（无 1000 万 R 证据）')
        return 0
    if len(sys.argv) >= 4 and sys.argv[1] == '--verify':
        level, path = sys.argv[2], sys.argv[3]
        try:
            with open(path, encoding='utf-8') as f:
                ev = json.load(f)
        except Exception as e:
            print('FAIL: 无法读取证据文件：%s' % e)
            return 1
        problems = validate(level, ev)
        if problems:
            print('FAIL: %s 证据不满足门槛：' % level)
            for p in problems:
                print('  - %s' % p)
            return 1
        print('PASS: %s 证据满足门槛（仍需人工签收原始日志）' % level)
        return 0
    print('用法: scale_gates.py --status | --self-test | --verify <S1..S5> <evidence.json>')
    return 2


if __name__ == '__main__':
    sys.exit(main())
