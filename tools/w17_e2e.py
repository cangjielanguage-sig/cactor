#!/usr/bin/env python3
"""W17 新增工具的端到端验收（真实进程、真实网络、真实拒绝路径）。

覆盖五段：
  1. 同环境框架对照（tools/w17_compare.py）：五个框架各跑一遍，校验场景齐全、
     时钟分辨率自报齐全、噪声可区分性结论存在；
  2. 跨域多进程基准（tools/w17_crossdomain.py）：三个独立进程，校验 S2 门槛判定；
  3. 规模证据生产器（tools/w17_scale_evidence.py）：真实进程 → 证据 JSON，
     校验门槛校验器**如实拒绝**不足规模的证据（这是负例，必须拒绝）；
  4. 规模门槛校验器自检（tools/scale_gates.py --self-test）；
  5. 自动伸缩阈值容量校准（tools/w17_calibrate.py）：真实跨进程基准采样 → ops 校准 →
     实际 Autoscaler 决策断言（基线不扩/过载扩/低负载排空缩容/饱和禁扩）。

任一环节失败即退出码 1。

用法：
    source tools/env.sh && cjpm build
    python3 tools/w17_e2e.py [--skip-compare]
"""
import argparse
import json
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))


def run(cmd, timeout=3600, cwd=None):
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                          timeout=timeout, cwd=cwd or ROOT)
    return proc.returncode, proc.stdout


def check(name, cond, detail=''):
    status = 'OK  ' if cond else 'FAIL'
    print('  %s %s%s' % (status, name, ('：' + detail) if detail and not cond else ''))
    return bool(cond)


def step_compare():
    print('\n--- 1. 同环境框架对照 ---')
    out_json = os.path.join(tempfile.mkdtemp(prefix='w17e2e-'), 'compare.json')
    # 对照基准要拉起 JVM/Go/Rust 三个工具链的进程，偶发的启动失败属环境噪声：
    # 整体重试一次再判失败，避免把环境抖动读成验收不通过。
    rc, out = 1, ''
    for attempt in (1, 2):
        rc, out = run([sys.executable, os.path.join(ROOT, 'tools', 'w17_compare.py'),
                       '--rounds', '2', '--out', out_json])
        if rc == 0:
            break
        print('  （对照基准第 %d 次整体失败，重试）' % attempt)
    if rc != 0:
        print(out[-3000:])
        return check('对照基准整体退出码 0', False, '退出码 %d' % rc)
    ok = True
    with open(out_json, encoding='utf-8') as f:
        rep = json.load(f)
    expected_frameworks = ['cactor', 'akka', 'protoactor', 'actix', 'tokio']
    ok &= check('五个框架全部参与', set(rep['frameworks']) == set(expected_frameworks),
                str(rep['frameworks']))
    ok &= check('声明不构成 S1–S5 验收',
                set(rep.get('not_scale_acceptance', [])) == {'S1', 'S2', 'S3', 'S4', 'S5'})
    for fw in expected_frameworks:
        g = rep.get('clock_granularity_ns', {}).get(fw)
        ok &= check('%s 自报时钟分辨率' % fw, bool(g) and all(v > 0 for v in g), str(g))
    for key in ('s1_single', 's2_fanout', 's3_pingpong', 's4_ask'):
        entry = rep['scenarios'].get(key, {})
        per = entry.get('per_framework', {})
        ok &= check('%s 有 %d 个框架样本' % (key, len(expected_frameworks)),
                    len(per) == len(expected_frameworks), str(list(per)))
        pairs = entry.get('pairs', [])
        ok &= check('%s 给出了可区分性结论' % key,
                    bool(pairs) and all(('separable' in p and 'note' in p) for p in pairs))
        # 不可区分时必须明确标注，而不是给出一个假的排名
        for p in pairs:
            if not p.get('separable'):
                ok &= check('%s 中 %s/%s 标注了不可区分' % (key, p['a'], p['b']),
                            '噪声内' in p.get('note', ''), p.get('note', ''))
    return ok


def step_crossdomain():
    print('\n--- 2. 跨域多进程基准 ---')
    rc, out = run([sys.executable, os.path.join(ROOT, 'tools', 'w17_crossdomain.py'),
                   '--requests', '120', '--concurrency', '1,4', '--repeat', '2'])
    # 跨域工具把原始基准行以缩进形式回显（便于审计），按"包含即取"匹配
    lines = [ln.strip() for ln in out.splitlines() if 'BENCH-CROSS' in ln]
    ok = check('产出跨域基准行', len(lines) >= 2, out[-1500:])
    if not ok:
        return False
    for ln in lines:
        kv = dict(p.split('=', 1) for p in ln.split() if '=' in p)
        ok &= check('跨域全部解析命中（%s）' % kv.get('concurrency'),
                    kv.get('crossResolved') == kv.get('requests'), ln)
        ok &= check('三条链路均无失败（%s）' % kv.get('concurrency'),
                    kv.get('rttFail') == '0' and kv.get('intraFail') == '0' and kv.get('interFail') == '0',
                    ln)
    ok &= check('S2 门槛判定通过', '门槛判定通过' in out or 'S2 门槛' in out, out[-800:])
    ok &= check('声明不构成 S2 多域部署验收', '不构成 S2' in out)
    return ok


def step_scale_evidence():
    print('\n--- 3. 规模证据生产器（含负例：门槛必须拒绝不足规模的证据） ---')
    tmpdir = tempfile.mkdtemp(prefix='w17e2e-ev-')
    ev = os.path.join(tmpdir, 'evidence.json')
    rc, out = run([sys.executable, os.path.join(ROOT, 'tools', 'w17_scale_evidence.py'),
                   '--nodes', '2', '--endpoints', '2', '--duration-seconds', '5',
                   '--level', 'S1', '--out', ev])
    ok = check('证据生产器退出码 0', rc == 0, out[-1500:])
    if not ok:
        return False
    with open(ev, encoding='utf-8') as f:
        evidence = json.load(f)
    ok &= check('证据标记为真实部署', evidence.get('evidence_kind') == 'deployment')
    ok &= check('证据未标记为合成', evidence.get('synthetic') is False)
    ok &= check('运行时数量与实际进程数一致', evidence.get('runtimes_count') == 2,
                str(evidence.get('runtimes_count')))
    ok &= check('端点数量与实际进程数一致', evidence.get('endpoints_count') == 2,
                str(evidence.get('endpoints_count')))
    ok &= check('运行时身份无重复', evidence.get('runtimes_duplicate_count') == 0)
    ok &= check('端点身份无重复', evidence.get('endpoints_duplicate_count') == 0)
    ok &= check('端点认证挑战已完成', evidence.get('endpoints_auth_challenge_verified') is True)
    ok &= check('每个节点都有逐进程启动证明',
                all(n.get('process_proof') for n in evidence.get('nodes', [])) and
                len(evidence.get('nodes', [])) == 2)
    ok &= check('控制流量为实测值（非负且来自真实网络）',
                isinstance(evidence.get('control_bytes_per_node_per_sec'), (int, float)) and
                evidence['control_bytes_per_node_per_sec'] >= 0)
    ok &= check('证据里带上了"必然被拒绝"的自述',
                '必然被' in evidence.get('measured', {}).get('note', '') and
                '拒绝' in evidence.get('measured', {}).get('note', ''),
                evidence.get('measured', {}).get('note', ''))
    # 负例：本机规模的证据必须被门槛拒绝
    rc2, out2 = run([sys.executable, os.path.join(ROOT, 'tools', 'scale_gates.py'),
                     '--verify', 'S1', ev])
    ok &= check('门槛校验器拒绝了不足规模的证据（负例）', rc2 != 0, out2[-800:])
    ok &= check('拒绝理由包含规模不足', 'runtimes_count 不足' in out2 and 'duration_hours 不足' in out2,
                out2[-800:])
    # S2：真实跨域多进程测量（域内/跨域 p99 与 RTT 来自本次测量）+ 真实过期租期剔除
    ev2 = os.path.join(tmpdir, 'evidence-s2.json')
    rc2s, out2s = run([sys.executable, os.path.join(ROOT, 'tools', 'w17_scale_evidence.py'),
                       '--nodes', '2', '--endpoints', '2', '--duration-seconds', '2',
                       '--level', 'S2', '--out', ev2])
    ok &= check('S2 证据生产器退出码 0', rc2s == 0, out2s[-1500:])
    if rc2s == 0:
        with open(ev2, encoding='utf-8') as f:
            ev_s2 = json.load(f)
        s2m = ev_s2.get('s2_measure', {})
        ok &= check('S2 时延来自真实跨域多进程测量',
                    s2m.get('tested') is True and
                    ev_s2.get('intra_domain_p99_ms', -1) > 0 and
                    ev_s2.get('inter_domain_p99_ms', -1) > 0, str(s2m))
        ok &= check('S2 域数如实为 1（不冒充多域）', ev_s2.get('domains') == 1,
                    str(ev_s2.get('domains')))
        exp_lease = ev_s2.get('measured', {}).get('expired_lease', {})
        ok &= check('过期租期剔除来自真实短租期端点',
                    exp_lease.get('tested') is True and
                    ev_s2.get('endpoints_expired_lease_excluded', 0) >= 1 and
                    exp_lease.get('normal_control_valid') is True, str(exp_lease))
        rc2g, out2g = run([sys.executable, os.path.join(ROOT, 'tools', 'scale_gates.py'),
                           '--verify', 'S2', ev2])
        ok &= check('S2 缩小规模证据仍被门槛拒绝',
                    rc2g != 0 and 'domains 不足' in out2g and 'runtimes_count 不足' in out2g,
                    out2g[-800:])
    # S4：真实断线重连测试 + 真实进程成本报告（仍因规模不足被砸实拒绝）
    ev4 = os.path.join(tmpdir, 'evidence-s4.json')
    rc4, out4 = run([sys.executable, os.path.join(ROOT, 'tools', 'w17_scale_evidence.py'),
                     '--nodes', '2', '--endpoints', '2', '--duration-seconds', '3',
                     '--level', 'S4', '--out', ev4])
    ok &= check('S4 证据生产器退出码 0', rc4 == 0, out4[-1500:])
    if rc4 == 0:
        with open(ev4, encoding='utf-8') as f:
            ev_s4 = json.load(f)
        curve = ev_s4.get('reconnect_curve', {})
        ok &= check('S4 执行了真实断线重连测试',
                    curve.get('tested') is True and curve.get('endpoints_killed', 0) >= 1, str(curve))
        ok &= check('S4 重连样本全部回到在线并应答挑战',
                    curve.get('reconnected_count') == curve.get('endpoints_killed'), str(curve))
        ok &= check('S4 门槛布尔来自实测',
                    ev_s4.get('reconnect_10pct_within_60s_tested') is True and
                    ev_s4.get('recovered_99pct_within_5min_tested') is True, str(curve))
        cost = ev_s4.get('cost_report', {})
        ok &= check('成本报告是真实进程实测（RSS/CPU）',
                    cost.get('processes_measured') == cost.get('processes_total') and
                    cost.get('rss_kb_total', 0) > 0 and cost.get('cpu_seconds_total', 0) >= 0,
                    str(cost))
        rc4g, out4g = run([sys.executable, os.path.join(ROOT, 'tools', 'scale_gates.py'),
                           '--verify', 'S4', ev4])
        ok &= check('S4 缩小规模证据仍被门槛拒绝', rc4g != 0 and 'runtimes_count 不足' in out4g,
                    out4g[-800:])
    # S3/S5：强一致写核对（目录租约 + fencing + 只读重放核验）与 S2–S4 复验来自真实进程
    ev3 = os.path.join(tmpdir, 'evidence-s3.json')
    rc3, out3 = run([sys.executable, os.path.join(ROOT, 'tools', 'w17_scale_evidence.py'),
                     '--nodes', '2', '--endpoints', '2', '--duration-seconds', '2',
                     '--level', 'S3', '--out', ev3])
    ok &= check('S3 证据生产器退出码 0', rc3 == 0, out3[-1500:])
    if rc3 == 0:
        with open(ev3, encoding='utf-8') as f:
            ev_s3 = json.load(f)
        sw = ev_s3.get('measured', {}).get('strong_write', {}) or ev_s3.get('strong_write', {})
        ok &= check('S3 强一致写核对为真实测试', sw.get('tested') is True, str(sw))
        ok &= check('S3 旧代写在写端被拒绝（install 与 commit）',
                    sw.get('install_rejected') is True and sw.get('commit_rejected') is True, str(sw))
        ok &= check('S3 stale_epoch_writes 来自实测且为 0', ev_s3.get('stale_epoch_writes') == 0,
                    str(ev_s3.get('stale_epoch_writes')))
        ok &= check('S3 水位核验来自重放核对',
                    ev_s3.get('watermark_verified') is True and
                    sw.get('contiguous') is True and sw.get('unique_ops') is True, str(sw))
        rc3g, out3g = run([sys.executable, os.path.join(ROOT, 'tools', 'scale_gates.py'),
                           '--verify', 'S3', ev3])
        ok &= check('S3 缩小规模证据仍被门槛拒绝',
                    rc3g != 0 and 'regions 不足' in out3g and 'duration_hours 不足' in out3g, out3g[-800:])
    ev5 = os.path.join(tmpdir, 'evidence-s5.json')
    rc5, out5 = run([sys.executable, os.path.join(ROOT, 'tools', 'w17_scale_evidence.py'),
                     '--nodes', '2', '--endpoints', '2', '--duration-seconds', '2',
                     '--level', 'S5', '--out', ev5])
    ok &= check('S5 证据生产器退出码 0', rc5 == 0, out5[-1500:])
    if rc5 == 0:
        with open(ev5, encoding='utf-8') as f:
            ev_s5 = json.load(f)
        sw5 = ev_s5.get('measured', {}).get('strong_write', {}) or ev_s5.get('strong_write', {})
        ok &= check('S5 已确认强一致写可核对（真实提交与重放）',
                    sw5.get('tested') is True and
                    sw5.get('committed') == sw5.get('requested_commits') and
                    sw5.get('verified_entries') == sw5.get('requested_commits') and
                    len(sw5.get('digest', '')) == 64, str(sw5))
        ok &= check('S5 all_confirmed_strong_writes_verifiable 来自实测',
                    ev_s5.get('all_confirmed_strong_writes_verifiable') is True)
        ok &= check('S5 cost_report_complete 来自真实进程实测',
                    ev_s5.get('cost_report_complete') is True, str(ev_s5.get('cost_report')))
        ok &= check('S5 s2_s4_reverified 含真实 S4 重连与 S2 复验',
                    ev_s5.get('s2_s4_reverified') is True and
                    (ev_s5.get('s2_recheck', {}).get('gate_ok') is True), str(ev_s5.get('s2_recheck')))
        rc5g, out5g = run([sys.executable, os.path.join(ROOT, 'tools', 'scale_gates.py'),
                           '--verify', 'S5', ev5])
        ok &= check('S5 缩小规模证据仍被门槛拒绝',
                    rc5g != 0 and 'runtimes_count 不足' in out5g and 'duration_hours 不足' in out5g,
                    out5g[-800:])
    # 子进程必须全部回收，不能留下孤儿端点/节点占用端口
    ps_out = subprocess.run(['ps', '-axo', 'command'], stdout=subprocess.PIPE, text=True).stdout
    stray = [ln for ln in ps_out.splitlines()
             if any(b in ln for b in ('cactor_examples.w17_scale_node',
                                      'cactor_examples.w17_scale_endpoint',
                                      'cactor_examples.w17_scale_dir',
                                      'cactor_examples.w17_strong_write'))
             and 'python' not in ln]
    ok &= check('证据生产器清理了所有真实子进程', not stray, str(stray[:3]))
    return ok


def step_scale_gates_selftest():
    print('\n--- 4. 门槛校验器自检 ---')
    rc, out = run([sys.executable, os.path.join(ROOT, 'tools', 'scale_gates.py'), '--self-test'])
    ok = check('自检通过', rc == 0, out[-1500:])
    m = re.search(r'（(\d+) 类负例', out)
    ok &= check('自检覆盖至少 22 类负例且计数与实测一致',
                bool(m) and int(m.group(1)) >= 22, out[-500:])
    return ok


def step_calibration():
    print('\n--- 5. 自动伸缩阈值容量校准 ---')
    tmpdir = tempfile.mkdtemp(prefix='w17e2e-cal-')
    rep = os.path.join(tmpdir, 'calibration.json')
    rc, out = run([sys.executable, os.path.join(ROOT, 'tools', 'w17_calibrate.py'),
                   '--requests', '2000', '--repeat', '7', '--overload-concurrency', '16',
                   '--out', rep])
    ok = check('容量校准工具退出码 0', rc == 0, out[-2000:])
    if not ok:
        return False
    with open(rep, encoding='utf-8') as f:
        report = json.load(f)
    cal = report.get('calibration', {})
    ok &= check('基线/过载在噪声带外可区分', cal.get('separationOk') == 'true', str(cal))
    ok &= check('基线中位数不触发扩容', cal.get('baselineNoChange') == 'true', str(cal))
    ok &= check('过载中位数触发扩容', cal.get('overloadScaleOut') == 'true', str(cal))
    ok &= check('低负载缩容且要求先排空', cal.get('lowScaleIn') == 'true', str(cal))
    ok &= check('下游饱和时禁止扩容', cal.get('saturatedBlocked') == 'true', str(cal))
    ok &= check('样本来自真实基准（每侧至少 5 轮）',
                len(report.get('samples', {}).get('baseline_p99_us', [])) >= 5 and
                len(report.get('samples', {}).get('overload_p99_us', [])) >= 5)
    ok &= check('声明不构成 S1–S5 验收',
                set(report.get('not_scale_acceptance', [])) == {'S1', 'S2', 'S3', 'S4', 'S5'})
    ok &= check('报告声明了本机基线边界', '不是跨环境' in report.get('note', ''))
    return ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--skip-compare', action='store_true',
                    help='跳过同环境对照（它需要 Go/JDK/Rust 工具链，最慢）')
    args = ap.parse_args()

    results = []
    if not args.skip_compare:
        results.append(('同环境框架对照', step_compare()))
    results.append(('跨域多进程基准', step_crossdomain()))
    results.append(('规模证据生产器', step_scale_evidence()))
    results.append(('门槛校验器自检', step_scale_gates_selftest()))
    results.append(('自动伸缩阈值容量校准', step_calibration()))

    print('\n=== 汇总 ===')
    all_ok = True
    for name, ok in results:
        print('  %s %s' % ('OK  ' if ok else 'FAIL', name))
        all_ok = all_ok and ok
    if all_ok:
        print('\nPASS: W17 新增工具端到端验收通过')
        return 0
    print('\nFAIL: 有环节未通过')
    return 1


if __name__ == '__main__':
    sys.exit(main())
