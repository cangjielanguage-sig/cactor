#!/usr/bin/env python3
"""W17 跨域基准（真实多进程回环 TCP 文本协议，含分位数、控制字节与进程 RSS）。

流程：
  1. 独立进程启动区域目录服务（`cactor_examples.w12_federation directory 0 federated`）；
  2. 子进程向目录登记一个域（`register`）；
  3. 以并发 1 与并发 4 分别跑 `bench-resolve` 与 `bench-forward`（每条请求真实 TCP 连接→请求→应答→关闭），
     每个配置重复 repeat 轮，报告中位数 p50/p95/p99/p99.9/avg、rps 与平均控制字节；
  4. 采集目录/目标进程的 RSS 与总体 CPU 时间；
  5. 明确声明 scope=loopback（本机回环），不构成 S1–S5 规模验收。

用法：
    source tools/env.sh && cjpm build
    python3 tools/w17_bench.py [--requests N] [--concurrency 1,4] [--repeat 3] [--out report.json]
"""
import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w12_federation')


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
    return env


def launch(cmd):
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env_with_lib())


def run(cmd, timeout=180):
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                          env=env_with_lib(), timeout=timeout)
    return proc.returncode, proc.stdout


def wait_line(proc, pattern, timeout=20.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        line = proc.stdout.readline()
        if not line:
            break
        m = re.search(pattern, line.decode('utf-8', 'replace'))
        if m:
            return m
    return None


def rss_kb(pid):
    try:
        out = subprocess.run(['ps', '-o', 'rss=', '-p', str(pid)], stdout=subprocess.PIPE, text=True).stdout.strip()
        return int(out.splitlines()[0].strip()) if out else 0
    except Exception:
        return 0


def parse_bench(line):
    kv = {}
    for part in line.split():
        if '=' in part:
            k, v = part.split('=', 1)
            kv[k] = v
    return kv


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--requests', type=int, default=400)
    ap.add_argument('--concurrency', default='1,4')
    ap.add_argument('--repeat', type=int, default=3)
    ap.add_argument('--out', default='')
    args = ap.parse_args()
    if not os.path.exists(BIN):
        print('找不到 %s，先执行：source tools/env.sh && cjpm build' % BIN, file=sys.stderr)
        return 1
    concurrencies = [int(x) for x in args.concurrency.split(',') if x.strip()]
    failures = []
    proc = launch([BIN, 'directory', '0', 'federated'])
    try:
        m = wait_line(proc, r'DIRECTORY (\w+) 127\.0\.0\.1:(\d+)')
        if not m:
            print('FAIL: 目录进程未就绪', file=sys.stderr)
            return 1
        port = int(m.group(2))
        rc, out = run([BIN, 'register', str(port), 'd1', 'region-a', '1', '0', '63'])
        if rc != 0 or 'REGISTERED d1' not in out:
            print('FAIL: 登记失败：%s' % out.strip(), file=sys.stderr)
            return 1
        rss_before = rss_kb(proc.pid)
        results = {'scope': 'loopback-cross-process-tcp-text', 'not_scale_acceptance': ['S1', 'S2', 'S3', 'S4', 'S5'],
                   'requests': args.requests, 'repeat': args.repeat, 'runs': [], 'median': {}}
        for mode in ('resolve', 'forward'):
            for conc in concurrencies:
                samples = []
                for r in range(args.repeat):
                    rc, out = run([BIN, 'bench-' + mode, str(port), str(args.requests), str(conc)])
                    line = None
                    for ln in out.splitlines():
                        if ln.startswith('BENCH-'):
                            line = ln
                            break
                    if rc != 0 or not line:
                        failures.append('%s c=%d r=%d 失败 rc=%s：%s' % (mode, conc, r, rc, out.strip()))
                        continue
                    kv = parse_bench(line)
                    if kv.get('ok') != str(args.requests) or kv.get('fail') != '0':
                        failures.append('%s c=%d r=%d 未全部成功：%s' % (mode, conc, r, line))
                        continue
                    samples.append({k: (int(v) if v.lstrip('-').isdigit() else v) for k, v in kv.items()})
                    results['runs'].append({'mode': mode, 'concurrency': conc, 'repeat': r,
                                            'p50_us': int(kv['p50Us']), 'p95_us': int(kv['p95Us']),
                                            'p99_us': int(kv['p99Us']), 'p999_us': int(kv['p999Us']),
                                            'avg_us': int(kv['avgUs']), 'rps': int(kv['rps']),
                                            'total_ms': int(kv['totalMs']),
                                            'req_bytes_avg': int(kv['reqBytesAvg']),
                                            'resp_bytes_avg': int(kv['respBytesAvg'])})
                if samples:
                    key = '%s-c%d' % (mode, conc)
                    med = {}
                    for field, out_name in [('p50Us', 'p50_us'), ('p95Us', 'p95_us'), ('p99Us', 'p99_us'),
                                            ('p999Us', 'p999_us'), ('avgUs', 'avg_us'), ('rps', 'rps'),
                                            ('reqBytesAvg', 'req_bytes_avg'), ('respBytesAvg', 'resp_bytes_avg')]:
                        med[out_name] = int(statistics.median([int(s[field]) for s in samples]))
                    results['median'][key] = med
                    print('OK  %-7s c=%d 中位数 p50=%dus p95=%dus p99=%dus p99.9=%dus rps=%d '
                          'bytes(req/resp)=%d/%d' % (mode, conc, med['p50_us'], med['p95_us'], med['p99_us'],
                                                     med['p999_us'], med['rps'], med['req_bytes_avg'],
                                                     med['resp_bytes_avg']))
        rss_after = rss_kb(proc.pid)
        results['server_rss_before_kb'] = rss_before
        results['server_rss_after_kb'] = rss_after
        print('INFO 目录进程 RSS %d KB -> %d KB；scope=loopback-cross-process-tcp-text '
              '（NOT S1/S2/S3/S4/S5；单机回环不代表多区部署与 72h S3）' % (rss_before, rss_after))
        if args.out:
            with open(args.out, 'w', encoding='utf-8') as f:
                json.dump(results, f, ensure_ascii=False, indent=2, sort_keys=True)
            print('INFO 报告写入 %s' % args.out)
    finally:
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
    print('\nPASS: W17 本地跨进程回环基准完成（真实 TCP 文本协议；不构成 S1–S5 规模验收）')
    return 0


if __name__ == '__main__':
    sys.exit(main())
