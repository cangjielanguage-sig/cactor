#!/usr/bin/env python3
"""W17 跨域多进程基准（真实独立进程链路 + S2 门槛公式核对）。

20261213 计划 §7 要求 W17 提供"跨域多区基准"，并给出 S2 的门槛公式：
    域内 p99 ≤ 50ms，域外 p99 ≤ 实测网络 RTT×2 + 100ms。
本脚本起 **3 个真实独立进程**（目录进程 + 本地域网关进程 + 远端域网关进程），
测出三条链路的分位数，并按公式核对域外 p99。

链路（每条都是真实 TCP 连接→请求→应答→关闭）：
    rtt   : 对远端域网关做一次最小往返 → 实测网络 RTT
    intra : 客户端 → 本地域网关（一跳，同域）
    inter : 客户端 → 目录进程（解析）→ 客户端 → 远端域网关（转发）（两跳，跨域）

诚实边界：本机回环的 RTT 在微秒量级，S2 公式在本机必然成立。
本脚本证明的是**多进程跨域链路成立且门槛判定逻辑正确**，**不是 S2 的多域部署验收**。
报告里始终标注 scope=loopback-cross-process。

用法：
    source tools/env.sh && cjpm build
    python3 tools/w17_crossdomain.py [--requests N] [--concurrency 1,4] [--repeat 3]
                                     [--out report.json]
"""
import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import time

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w12_federation')

# S2 门槛（20261212 §11.2）
S2_INTRA_P99_MS = 50.0
S2_INTER_FORMULA_SLACK_MS = 100.0


def runtime_lib_dirs():
    dirs = []
    home = os.environ.get('CANGJIE_HOME', '')
    candidates = ([home] if home else []) + [os.path.expanduser('~/cangjie'),
                                            os.path.expanduser('~/.cangjie/1.2.0/cangjie')]
    for c in candidates:
        for arch in ('aarch64', 'x64'):
            p = os.path.join(c, 'runtime', 'lib', 'darwin_%s_cjnative' % arch)
            if os.path.isdir(p):
                dirs.append(p)
    return ':'.join(dirs)


def env_with_lib():
    env = dict(os.environ)
    lib = runtime_lib_dirs()
    if lib:
        env['DYLD_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_LIBRARY_PATH', '')
        env['DYLD_FALLBACK_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_FALLBACK_LIBRARY_PATH', '')
    env['CACTOR_LOG_LEVEL'] = 'error'
    return env


def launch(args):
    return subprocess.Popen([BIN] + args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            env=env_with_lib())


def run(args, timeout=300):
    proc = subprocess.run([BIN] + args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, env=env_with_lib(), timeout=timeout)
    return proc.returncode, proc.stdout


def wait_line(proc, pattern, timeout=30.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        line = proc.stdout.readline()
        if not line:
            break
        m = re.search(pattern, line.decode('utf-8', 'replace'))
        if m:
            return m
    return None


def parse_kv(line):
    kv = {}
    for part in line.split():
        if '=' in part:
            k, v = part.split('=', 1)
            kv[k] = v
    return kv


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--requests', type=int, default=300)
    ap.add_argument('--concurrency', default='1,4')
    ap.add_argument('--repeat', type=int, default=3)
    ap.add_argument('--out', default='')
    args = ap.parse_args()

    if not os.path.exists(BIN):
        print('找不到 %s，先执行：source tools/env.sh && cjpm build' % BIN, file=sys.stderr)
        return 1

    concurrencies = [int(x) for x in args.concurrency.split(',') if x.strip()]
    failures = []

    # 三个真实独立进程：目录 + 本地域网关 + 远端域网关
    dir_proc = launch(['directory', '0', 'federated'])
    local_proc = launch(['domain', '0', 'local', 'region-a'])
    remote_proc = launch(['domain', '0', 'remote', 'region-b'])
    procs = [('directory', dir_proc), ('local', local_proc), ('remote', remote_proc)]
    try:
        m = wait_line(dir_proc, r'DIRECTORY (\w+) 127\.0\.0\.1:(\d+)')
        if not m:
            print('FAIL: 目录进程未就绪', file=sys.stderr)
            return 1
        dir_port = int(m.group(2))
        m = wait_line(local_proc, r'DOMAIN (\w+) 127\.0\.0\.1:(\d+)')
        if not m:
            print('FAIL: 本地域网关进程未就绪', file=sys.stderr)
            return 1
        local_port = int(m.group(2))
        m = wait_line(remote_proc, r'DOMAIN (\w+) 127\.0\.0\.1:(\d+)')
        if not m:
            print('FAIL: 远端域网关进程未就绪', file=sys.stderr)
            return 1
        remote_port = int(m.group(2))
        print('INFO 三个独立进程就绪：目录=%d 本地域=%d 远端域=%d' % (dir_port, local_port, remote_port))

        # 目录里登记"远端域"，网关指向远端域进程的真实地址
        rc, out = run(['register', str(dir_port), 'remote', 'region-b', '1', '0', '63',
                       '127.0.0.1', str(remote_port)])
        if rc != 0 or 'REGISTERED remote' not in out:
            print('FAIL: 远端域登记失败：%s' % out.strip(), file=sys.stderr)
            return 1

        results = {
            'scope': 'loopback-cross-process',
            'not_scale_acceptance': ['S1', 'S2', 'S3', 'S4', 'S5'],
            'note': '回环网络的 RTT 在微秒量级，S2 门槛公式在本机必然成立；'
                    '本测量证明多进程跨域链路成立与门槛判定逻辑正确，不是 S2 多域部署验收。',
            'requests': args.requests,
            'repeat': args.repeat,
            'processes': {'directory_port': dir_port, 'local_domain_port': local_port,
                          'remote_domain_port': remote_port},
            'runs': [],
            'median': {},
        }

        for conc in concurrencies:
            samples = []
            for r in range(args.repeat):
                rc, out = run(['bench-cross', str(dir_port), str(local_port), str(remote_port),
                                str(args.requests), str(conc)])
                line = None
                for ln in out.splitlines():
                    if ln.startswith('BENCH-CROSS'):
                        line = ln
                        break
                if rc != 0 or not line:
                    failures.append('c=%d r=%d 失败 rc=%s：%s' % (conc, r, rc, out.strip()[-500:]))
                    continue
                kv = parse_kv(line)
                if kv.get('rttFail') != '0' or kv.get('intraFail') != '0' or kv.get('interFail') != '0':
                    failures.append('c=%d r=%d 存在失败：%s' % (conc, r, line))
                    continue
                if kv.get('crossResolved') != str(args.requests):
                    failures.append('c=%d r=%d 跨域解析未全部命中：%s' % (conc, r, line))
                    continue
                # 原样回显子进程产出的基准行：审计与端到端断言都要看原始数据，
                # 不能只看二次加工后的汇总。
                print('    ' + line)
                samples.append({k: int(v) for k, v in kv.items() if v.lstrip('-').isdigit()})
                results['runs'].append({
                    'concurrency': conc, 'repeat': r,
                    'rtt_p50_us': int(kv['rttP50Us']), 'rtt_p99_us': int(kv['rttP99Us']),
                    'intra_p50_us': int(kv['intraP50Us']), 'intra_p99_us': int(kv['intraP99Us']),
                    'inter_p50_us': int(kv['interP50Us']), 'inter_p99_us': int(kv['interP99Us']),
                    'cross_resolved': int(kv['crossResolved']),
                })
            if not samples:
                continue
            med = {}
            for field in ('rttP50Us', 'rttP99Us', 'intraP50Us', 'intraP99Us', 'interP50Us', 'interP99Us'):
                med[field] = int(statistics.median([s[field] for s in samples]))
            results['median']['c%d' % conc] = med

            # S2 门槛核对（公式在微秒域上计算，阈值用毫秒换算）
            rtt_ms = med['rttP99Us'] / 1000.0
            intra_ms = med['intraP99Us'] / 1000.0
            inter_ms = med['interP99Us'] / 1000.0
            intra_ok = intra_ms <= S2_INTRA_P99_MS
            inter_limit = rtt_ms * 2 + S2_INTER_FORMULA_SLACK_MS
            inter_ok = inter_ms <= inter_limit
            results.setdefault('gate', {})['c%d' % conc] = {
                'rtt_ms': rtt_ms,
                'intra_p99_ms': intra_ms,
                'intra_limit_ms': S2_INTRA_P99_MS,
                'intra_ok': intra_ok,
                'inter_p99_ms': inter_ms,
                'inter_limit_ms': inter_limit,
                'inter_formula': 'RTT*2+%gms' % S2_INTER_FORMULA_SLACK_MS,
                'inter_ok': inter_ok,
            }
            print('OK  c=%-2d 中位数 RTT p50=%dus p99=%dus | 域内 p50=%dus p99=%dus | 跨域 p50=%dus p99=%dus'
                  % (conc, med['rttP50Us'], med['rttP99Us'], med['intraP50Us'], med['intraP99Us'],
                     med['interP50Us'], med['interP99Us']))
            print('    S2 门槛：域内 p99 %.3fms ≤ %.0fms → %s；跨域 p99 %.3fms ≤ RTT×2+%.0fms=%.3fms → %s'
                  % (intra_ms, S2_INTRA_P99_MS, '通过' if intra_ok else '不通过',
                     inter_ms, S2_INTER_FORMULA_SLACK_MS, inter_limit, '通过' if inter_ok else '不通过'))

        if args.out:
            with open(args.out, 'w', encoding='utf-8') as f:
                json.dump(results, f, ensure_ascii=False, indent=2, sort_keys=True)
            print('INFO 报告写入 %s' % args.out)
    finally:
        for _name, proc in procs:
            try:
                proc.kill()
                proc.wait(timeout=10)
            except Exception:
                pass

    if failures:
        print('\nFAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    if not results.get('median'):
        print('\nFAIL: 没有得到任何有效样本')
        return 1
    # 门槛判定必须全部通过才算本轮链路成立
    for key, g in results.get('gate', {}).items():
        if not (g['intra_ok'] and g['inter_ok']):
            print('\nFAIL: %s 的 S2 门槛判定未通过' % key)
            return 1
    print('\nPASS: 跨域多进程基准完成（真实独立进程链路；回环 RTT，不构成 S2 多域部署验收）')
    return 0


if __name__ == '__main__':
    sys.exit(main())
