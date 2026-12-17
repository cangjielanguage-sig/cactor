#!/usr/bin/env python3
"""W17 自动伸缩阈值容量校准（真实跨进程基准采样 → cactor_ops 校准 → 实际 Autoscaler 决策断言）。

计划 20261213 第 13 节把"自动扩缩容阈值未做容量校准"列为 W17 缺口。本工具补上这一段的**本地**
可复现闭环：
  1. 调用 `tools/w17_bench.py` 起真实目录进程与真实 TCP 连接，测同一目录服务在**基线并发**与
     **过载并发**下各 repeat 轮的 `resolve` p99 时延样本；
  2. 把原始样本交给 `cactor_examples.w17_ops calibrate`（调用 `cactor_ops.calibrateLatencyScalePolicy`）
     计算中位数、MAD 噪声带、可区分性，并构造 `ScalePolicy`；
  3. 由同一个进程里的真实 `Autoscaler` 对基线/过载/低负载/下游饱和四种输入给出决策：
     基线不得扩容、过载必须扩容、低负载缩容且 `drainFirst=true`、下游饱和时禁止扩容；
  4. 任一环节失败退出码 1。

诚实边界：样本来自本机回环（单机、单会话），噪声带按 MAD 估算；校准结果是**本机基线**，
不是跨环境/多区容量结论，也不构成 S1–S5 规模验收，阈值上生产仍需在目标环境复测。
"""
import argparse
import json
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
OPS_BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w17_ops')
BENCH = os.path.join(ROOT, 'tools', 'w17_bench.py')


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


def run(cmd, timeout=600):
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                          env=env_with_lib(), timeout=timeout)
    return proc.returncode, proc.stdout


def parse_kv(line):
    kv = {}
    for part in line.split():
        if '=' in part:
            k, v = part.split('=', 1)
            kv[k] = v
    return kv


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--requests', type=int, default=3000, help='每轮每条链路请求数')
    ap.add_argument('--repeat', type=int, default=7, help='每个并发配置的采样轮数')
    ap.add_argument('--baseline-concurrency', type=int, default=1)
    ap.add_argument('--overload-concurrency', type=int, default=16)
    ap.add_argument('--trigger-ratio', default='1.2')
    ap.add_argument('--scale-down-ratio', default='0.5')
    ap.add_argument('--out', default='')
    args = ap.parse_args()

    if not os.path.exists(OPS_BIN):
        print('找不到 %s，先执行：source tools/env.sh && cjpm build' % OPS_BIN, file=sys.stderr)
        return 1
    if not os.path.exists(BENCH):
        print('找不到 %s' % BENCH, file=sys.stderr)
        return 1
    if args.baseline_concurrency == args.overload_concurrency:
        print('FAIL: 基线并发与过载并发不能相同', file=sys.stderr)
        return 1

    bench_dir = tempfile.mkdtemp(prefix='w17cal-')
    bench_json = os.path.join(bench_dir, 'bench.json')
    rc, out = run([sys.executable, BENCH, '--requests', str(args.requests),
                   '--concurrency', '%d,%d' % (args.baseline_concurrency, args.overload_concurrency),
                   '--repeat', str(args.repeat), '--out', bench_json])
    if rc != 0 or not os.path.exists(bench_json):
        print(out[-3000:], file=sys.stderr)
        print('FAIL: 基准采样失败（rc=%s）' % rc, file=sys.stderr)
        return 1
    with open(bench_json, encoding='utf-8') as f:
        bench = json.load(f)

    def collect(conc):
        return [r['p99_us'] for r in bench['runs']
                if r['mode'] == 'resolve' and r['concurrency'] == conc]

    baseline = collect(args.baseline_concurrency)
    overload = collect(args.overload_concurrency)
    if len(baseline) < 2 or len(overload) < 2:
        print('FAIL: 样本数不足（baseline=%d overload=%d）' % (len(baseline), len(overload)),
              file=sys.stderr)
        return 1
    print('INFO 真实采样（resolve p99 us）：基线并发 %d = %s；过载并发 %d = %s'
          % (args.baseline_concurrency, baseline, args.overload_concurrency, overload))

    csv_b = ','.join(str(x) for x in baseline)
    csv_o = ','.join(str(x) for x in overload)
    rc, out = run([OPS_BIN, 'calibrate', args.trigger_ratio, args.scale_down_ratio, csv_b, csv_o])
    line = None
    for ln in out.splitlines():
        if ln.startswith('CALIBRATE '):
            line = ln
            break
    if rc != 0 or not line:
        print(out[-2000:], file=sys.stderr)
        print('FAIL: 校准示例未产出 CALIBRATE 行（rc=%s）' % rc, file=sys.stderr)
        return 1
    print('INFO ' + line)
    kv = parse_kv(line)
    problems = []
    if kv.get('separationOk') != 'true':
        problems.append('基线/过载在噪声带内不可区分（separationOk=%s）：拒绝把噪声当容量信号'
                        % kv.get('separationOk'))
    if kv.get('baselineNoChange') != 'true':
        problems.append('基线中位数触发了扩容（baselineNoChange=%s）' % kv.get('baselineNoChange'))
    if kv.get('overloadScaleOut') != 'true':
        problems.append('过载中位数未触发扩容（overloadScaleOut=%s）' % kv.get('overloadScaleOut'))
    if kv.get('lowScaleIn') != 'true':
        problems.append('低负载未缩容或缺少 drainFirst（lowScaleIn=%s）' % kv.get('lowScaleIn'))
    if kv.get('saturatedBlocked') != 'true':
        problems.append('下游饱和时未禁止扩容（saturatedBlocked=%s）' % kv.get('saturatedBlocked'))
    try:
        if int(kv.get('targetLatency', '0')) <= 0:
            problems.append('targetLatency 非正：%s' % kv.get('targetLatency'))
        if int(kv.get('overloadDesired', '0')) <= 2:
            problems.append('过载未增加副本：%s' % kv.get('overloadDesired'))
        if int(kv.get('scaleDownThreshold', '0')) >= int(kv.get('targetLatency', '0')):
            problems.append('缩容阈值未低于目标时延')
    except ValueError as e:
        problems.append('CALIBRATE 字段解析失败：%s' % e)

    report = {
        'scope': 'local-loopback-calibration',
        'not_scale_acceptance': ['S1', 'S2', 'S3', 'S4', 'S5'],
        'note': '本机回环真实 TCP 基准样本校准的本地阈值；噪声带为 MAD，样本为单机单会话，'
                '不是跨环境/多区容量结论。',
        'requested': {
            'requests': args.requests,
            'repeat': args.repeat,
            'baseline_concurrency': args.baseline_concurrency,
            'overload_concurrency': args.overload_concurrency,
            'trigger_ratio': args.trigger_ratio,
            'scale_down_ratio': args.scale_down_ratio,
        },
        'samples': {
            'baseline_p99_us': baseline,
            'overload_p99_us': overload,
        },
        'bench_median': bench.get('median', {}),
        'calibration': kv,
        'problems': problems,
    }
    if args.out:
        with open(args.out, 'w', encoding='utf-8') as f:
            json.dump(report, f, ensure_ascii=False, indent=2, sort_keys=True)
        print('INFO 校准报告写入 %s' % args.out)

    if problems:
        print('\nFAIL: 容量校准未通过：')
        for p in problems:
            print('  - %s' % p)
        return 1
    print('\nPASS: 自动伸缩阈值容量校准通过（基线不扩 / 过载扩容 / 低负载缩容排空 / 饱和禁扩；'
          '仅本机基线，不构成 S1–S5 验收）')
    return 0


if __name__ == '__main__':
    sys.exit(main())
