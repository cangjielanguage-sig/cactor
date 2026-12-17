#!/usr/bin/env python3
"""W17 同环境框架对照基准（CActor / Akka / protoactor-go / Actix / Tokio）。

20261213 计划 §7 要求 W17 提供"同环境对照"：在同一台机器、同一口径下与其它 Actor 框架比较。
本工具是 §13/§15/§16 记录的"同环境框架对照未做"这一缺口的落地。

关键设计（为什么这样才算对照，而不是各跑各的自嗨数字）：

1. **场景一致**：五个框架跑的是同一组四个场景、同一消息数、同一计时口径——
   [1] 单 Actor 吞吐（100 万条）、[2] 扇出吞吐（8 发送方 × 100 Actor，共 200 万条）、
   [3] ping-pong 往返延迟（2 万次，丢弃前 10%）、[4] Ask 往返延迟（2 万次，丢弃前 10%）。
   CActor 用 `CACTOR_BENCH_SCENES=core`，protoactor 用 `basic` 模式，Rust 用
   `parity_benchmark`——都是上面四个场景，输出格式与 Akka/CActor 逐字一致，便于统一解析。

2. **交替跑（round-robin）**：不是"先跑完 CActor 再跑 Akka"。机器负载会随时间漂移
   （后台同步、散热、其他会话），先跑的框架会系统性地占到便宜/吃亏。按
   `轮次 → 框架` 交替执行，让漂移在所有框架上均匀分布。

3. **噪声标定（不掩盖噪声）**：每个框架每个场景在多轮里给出多个样本，先算出该场景
   自身的相对波动（CV = 标准差/均值，以及极差比）。跨框架比较时，只有当两个中位数
   的差距**超过双方噪声带**时才判定"可区分"；否则明确标注"在噪声内，不可区分"。
   这一条是硬要求：不把噪声当排名。

4. **不承诺绝对性能**：报告里写明这是本机、单机、单次会话的观测值，不是跨环境承诺。

用法：
    source tools/env.sh && cjpm build
    python3 tools/w17_compare.py [--rounds 3] [--frameworks cactor,akka,protoactor,actix,tokio]
                                  [--out report.json] [--markdown report.md]

退出码：0 = 全部框架的每个场景都有足够样本且解析成功；1 = 有框架跑不起来/样本不足。
"""
import argparse
import json
import os
import re
import statistics
import time
import subprocess
import sys

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

CACTOR_BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.real_benchmark')
AKKA_RUN = os.path.join(ROOT, 'bench', 'akka', 'run.sh')
PROTOACTOR_BIN = os.path.join(ROOT, 'bench', 'protoactor', 'protoactor-bench')
PARITY_BIN = os.path.join(ROOT, 'rust_benchmark', 'target', 'release', 'parity_benchmark')

# 场景键 → (正则, 指标名, 方向)。direction=higher 表示越大越好，lower 表示越小越好。
SCENARIOS = [
    ('s1_single', r'^\[1\] 单 Actor 吞吐：.*→ (\d+) msg/s', 'msg_per_sec', 'higher'),
    ('s2_fanout', r'^\[2\] 扇出吞吐：.*→ (\d+) msg/s', 'msg_per_sec', 'higher'),
    ('s3_pingpong', r'\[3\] ping-pong 往返延迟:.*P50=([\d.]+)µs P99=([\d.]+)µs', 'p99_us', 'lower'),
    ('s4_ask', r'\[4\] Ask 往返延迟:.*P50=([\d.]+)µs P99=([\d.]+)µs', 'p99_us', 'lower'),
]

# 每个框架的运行方式与"取哪一轮"策略。
# akka/actix/tokio 需要预热（JIT / 运行时 lazy 初始化），取最后一轮；
# protoactor（Go，无 JIT）与 CActor（无 JIT）取唯一一轮。
FRAMEWORKS = {
    'cactor': {
        'cmd': lambda rounds: [CACTOR_BIN],
        'env': {'CACTOR_BENCH_SCENES': 'core', 'CACTOR_LOG_LEVEL': 'error'},
        'warmup_rounds': 0,
        'need_build': [CACTOR_BIN],
        # 扇出发送方数走环境变量（CActor 基准已有的入口）
        'senders_env': 'CACTOR_BENCH_SENDERS',
    },
    'akka': {
        # core 模式：只跑对照场景 1–4，跳过场景 5（远程 TCP）。
        # 场景 5 收尾时的 Artery 连接中止是竞态，退出码偶发非 0（实测 35），
        # 会让整轮对照随机丢样本——它本来就不属于跨框架对照口径。
        'cmd': lambda rounds: ['bash', AKKA_RUN, 'core', '3'],
        'env': {},
        'warmup_rounds': 2,
        'need_build': [AKKA_RUN],
        # bench/akka/run.sh <core> <轮数> <扇出发送方数>
        'senders_arg': 3,
    },
    'protoactor': {
        'cmd': lambda rounds: [PROTOACTOR_BIN, 'basic'],
        'env': {},
        'warmup_rounds': 0,
        'need_build': [PROTOACTOR_BIN],
        # protoactor-bench basic <扇出发送方数>
        'senders_arg': 2,
    },
    'actix': {
        'cmd': lambda rounds: [PARITY_BIN, 'actix', '3'],
        'env': {},
        'warmup_rounds': 2,
        'need_build': [PARITY_BIN],
        # parity_benchmark <框架> <轮数> <扇出发送方数>
        'senders_arg': 3,
    },
    'tokio': {
        'cmd': lambda rounds: [PARITY_BIN, 'tokio', '3'],
        'env': {},
        'warmup_rounds': 2,
        'need_build': [PARITY_BIN],
        'senders_arg': 3,
    },
}

DEFAULT_ORDER = ['cactor', 'akka', 'protoactor', 'actix', 'tokio']


def system_load_avg():
    """系统 1 分钟负载均值（macOS/Linux 通用）。

    负载高时墙钟吞吐会被压垮、时延会被拉长，且各框架受影响程度不同——
    这种环境下的"排名"没有意义。20261212 §10.2 要求"先校准噪声，置信不足不下结论"，
    因此工具在高负载下必须拒绝给出可区分性结论。
    """
    try:
        return os.getloadavg()[0]
    except (AttributeError, OSError):
        return None


def ambient_load(samples=3, interval=2.0):
    """采样若干次取最大值，作为**环境本底负载**。

    必须在本基准**开跑之前**测：基准自己会起 14 个调度线程 + N 个发送方线程，
    跑起来之后的 load 里含自己的贡献，不能用来判断"环境是否被别的任务占满"。
    """
    vals = []
    for i in range(samples):
        v = system_load_avg()
        if v is not None:
            vals.append(v)
        if i + 1 < samples:
            time.sleep(interval)
    return max(vals) if vals else None


def runtime_lib_dirs():
    """仓颉运行库目录（macOS 上直接跑编译产物需要）。"""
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


def env_with_lib(extra):
    env = dict(os.environ)
    lib = runtime_lib_dirs()
    if lib:
        env['DYLD_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_LIBRARY_PATH', '')
        env['DYLD_FALLBACK_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_FALLBACK_LIBRARY_PATH', '')
    env.update(extra)
    return env


def parse_output(text):
    """从基准输出里抽出每个场景的指标值。

    返回 {scenario_key: {metric: value}}。多个框架都用同一份正则：
      - 吞吐行在行首（"[1] ..." / "[2] ..."），
      - 延迟行带前导空格（"  [3] ..." / "  [4] ..."）。
    对 Akka（3 轮）与 Rust（3 轮），同一条正则会匹配多次——保留**最后一次**，
    即预热后的那一轮。
    """
    result = {}
    # 时钟分辨率：每个框架自报。跨框架的时延对比必须带上它——
    # 仓颉 MonoTime 在 macOS 上是微秒粒度，Go/JVM/Rust 是纳秒级，
    # 不区分就会把"计时精度差异"读成"框架性能差异"。
    m = re.search(r'^\[0\] 时钟分辨率：(\d+)ns', text, re.M)
    if m:
        result['_clock_granularity_ns'] = int(m.group(1))
    for key, pattern, metric, _direction in SCENARIOS:
        matches = re.findall(pattern, text, re.M)
        if not matches:
            continue
        last = matches[-1]
        if isinstance(last, tuple):
            # 延迟场景：P50 与 P99 两个捕获组
            value = float(last[1])
            result[key] = {metric: value, 'p50_us': float(last[0])}
        else:
            result[key] = {metric: float(last)}
    return result


def run_framework(name, spec, senders=None):
    """跑一个框架并解析结果。

    进程启动失败（JVM 冷启动被系统拒绝、端口临时占用等）是**环境噪声**，不是框架性能问题。
    因此失败时重试一次；连续两次都失败才判该框架这一轮不可用。

    senders：扇出发送方数（20261212 §10.2 的并发度扫描维度 1/4/16/可用核数）。
    每个框架的传参方式不同（CActor 走环境变量，其余走位置参数），由 spec 声明。
    """
    last_error = None
    for attempt in (1, 2):
        cmd = list(spec['cmd'](None))
        extra_env = dict(spec.get('env', {}))
        if senders is not None:
            if 'senders_env' in spec:
                extra_env[spec['senders_env']] = str(senders)
            elif 'senders_arg' in spec:
                idx = spec['senders_arg']
                while len(cmd) <= idx:
                    cmd.append('')
                cmd[idx] = str(senders)
        env = env_with_lib(extra_env)
        try:
            proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                  env=env, timeout=1200)
        except subprocess.TimeoutExpired as e:
            last_error = RuntimeError('%s 超时：%s' % (name, e))
            continue
        if proc.returncode != 0:
            last_error = RuntimeError('%s 退出码 %d：\n%s' % (name, proc.returncode, proc.stdout[-2000:]))
            continue
        parsed = parse_output(proc.stdout)
        missing = [k for k, _p, _m, _d in SCENARIOS if k not in parsed]
        if missing:
            last_error = RuntimeError('%s 缺少场景 %s，输出：\n%s' % (name, ','.join(missing), proc.stdout[-2000:]))
            continue
        if '_clock_granularity_ns' not in parsed:
            last_error = RuntimeError('%s 未自报时钟分辨率（[0] 时钟分辨率 行缺失），'
                                     '无法判断时延对比是否受计时精度影响' % name)
            continue
        return parsed
    raise last_error


def noise_band(samples):
    """样本的相对波动：CV（标准差/均值）与极差比。

    CV 在样本少（<3）时不可靠，返回 None。
    """
    if len(samples) < 2:
        return None
    mean = statistics.fmean(samples)
    if mean == 0:
        return None
    cv = statistics.stdev(samples) / mean if len(samples) > 1 else 0.0
    lo, hi = min(samples), max(samples)
    spread = (hi - lo) / mean
    return {'cv': cv, 'spread': spread, 'min': lo, 'max': hi, 'median': statistics.median(samples)}


def compare(median_a, median_b, cv_a, cv_b):
    """判定两个中位数是否可区分。

    规则：相对差距必须大于双方噪声带（取 CV 的较大者，并留 2 倍余量）与一个下限阈值。
    否则判定"在噪声内"——这是硬要求，避免把噪声读成排名。
    """
    if not median_a or not median_b:
        return False, None
    rel = abs(median_a - median_b) / max(median_a, median_b)
    band = max(cv_a or 0.0, cv_b or 0.0) * 2.0
    floor = 0.05  # 5% 以下一律视为噪声内：跨语言运行时差异本身就有这个量级
    return rel > max(band, floor), rel


def analyze_level(per_level, names, load_ok=True):
    """统计一个并发度档位：每场景的中位数/离散度 + 跨框架可区分性。

    load_ok=False（机器被其它负载占满）时，仍统计并保留原始样本，
    但**不判定可区分性**——高负载下各框架受压程度不同，
    此时的"排名"是噪声而不是信号（20261212 §10.2：置信不足不下结论）。
    """
    out = {'scenarios': {}, 'load_ok': load_ok}
    for key, _p, metric, direction in SCENARIOS:
        entry = {'metric': metric, 'direction': direction, 'per_framework': {}}
        for n in names:
            vals = per_level[n][key]
            if not vals:
                continue
            nb = noise_band(vals)
            entry['per_framework'][n] = {
                'samples': vals,
                'median': statistics.median(vals),
                'mean': statistics.fmean(vals),
                'cv': nb['cv'] if nb else None,
                'spread': nb['spread'] if nb else None,
            }
        # 跨框架可区分性：逐对比较中位数差距是否超出噪声带
        pairs = []
        present = [n for n in names if n in entry['per_framework']]
        for i in range(len(present)):
            for j in range(i + 1, len(present)):
                a, b = present[i], present[j]
                av = entry['per_framework'][a]
                bv = entry['per_framework'][b]
                sep, rel = compare(av['median'], bv['median'], av.get('cv'), bv.get('cv'))
                if not load_ok:
                    sep = False
                    note = '机器负载过高，置信不足，不下结论'
                else:
                    note = '差距超出噪声带' if sep else '在噪声内，不可区分'
                pairs.append({
                    'a': a, 'b': b,
                    'median_a': av['median'], 'median_b': bv['median'],
                    'relative_gap': rel,
                    'separable': sep,
                    'note': note,
                })
        entry['pairs'] = pairs
        out['scenarios'][key] = entry
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--rounds', type=int, default=3, help='交替轮次（每轮每个框架跑一次）')
    ap.add_argument('--frameworks', default=','.join(DEFAULT_ORDER))
    ap.add_argument('--out', default='')
    ap.add_argument('--markdown', default='')
    ap.add_argument('--skip-build', action='store_true',
                    help='不尝试构建 protoactor/rust 基准（用于只跑已构建好的框架）')
    ap.add_argument('--senders-sweep', action='store_true',
                    help='按 20261212 §10.2 扫扇出并发度（1/4/16/可用核数），'
                         '每个并发度都做完整的交替对照')
    ap.add_argument('--senders', default='',
                    help='指定单个扇出发送方数（覆盖默认的 8）')
    args = ap.parse_args()

    names = [n.strip() for n in args.frameworks.split(',') if n.strip()]
    unknown = [n for n in names if n not in FRAMEWORKS]
    if unknown:
        print('未知框架：%s（可用：%s）' % (','.join(unknown), ','.join(FRAMEWORKS)), file=sys.stderr)
        return 2

    missing_bins = []
    for n in names:
        for p in FRAMEWORKS[n]['need_build']:
            if not os.path.exists(p):
                missing_bins.append((n, p))
    if missing_bins:
        for n, p in missing_bins:
            print('缺少 %s 的产物：%s' % (n, p), file=sys.stderr)
        print('提示：CActor 用 `source tools/env.sh && cjpm build`；'
              'protoactor 用 `cd bench/protoactor && go build -o protoactor-bench .`；'
              'Rust 用 `cd rust_benchmark && cargo build --release --bin parity_benchmark`。',
              file=sys.stderr)
        return 1

    if not args.skip_build:
        # protoactor：需要时构建（Go 依赖已在本机缓存）
        if 'protoactor' in names and not os.path.exists(PROTOACTOR_BIN):
            print('INFO 构建 protoactor-go 基准…')
            subprocess.run(['go', 'build', '-o', 'protoactor-bench', '.'],
                           cwd=os.path.join(ROOT, 'bench', 'protoactor'), check=True)
        # Rust parity：需要时构建
        if ('actix' in names or 'tokio' in names) and not os.path.exists(PARITY_BIN):
            print('INFO 构建 Rust parity 基准…')
            subprocess.run(['cargo', 'build', '--release', '--bin', 'parity_benchmark'],
                           cwd=os.path.join(ROOT, 'rust_benchmark'), check=True)

    # 样本收集：samples[framework][scenario] = [值, ...]
    samples = {n: {s[0]: [] for s in SCENARIOS} for n in names}
    granularity = {}
    failures = []

    # 并发度档位：20261212 §10.2 要求"1/4/16/可用核数"。
    # 默认只跑 8（历史口径），开 --senders-sweep 才扫全档位。
    cores = os.cpu_count() or 4
    if args.senders:
        sweep_levels = [int(x) for x in args.senders.split(',') if x.strip()]
    elif args.senders_sweep:
        sweep_levels = sorted(set([1, 4, 16, cores]))
    else:
        sweep_levels = [8]

    all_sweep = {}
    # 本底负载必须在跑基准之前测（基准自身的线程不计入环境占用）
    load_before = ambient_load()
    for senders in sweep_levels:
        print('=== 同环境对照：%d 轮交替，框架：%s，扇出发送方数=%d ==='
              % (args.rounds, ', '.join(names), senders))
        for r in range(args.rounds):
            for n in names:
                spec = FRAMEWORKS[n]
                try:
                    parsed = run_framework(n, spec, senders=senders)
                except Exception as e:  # noqa: BLE001 - 单框架失败要如实报告，不影响其它框架
                    failures.append('发送方=%d 第 %d 轮 %s：%s' % (senders, r + 1, n, e))
                    print('  轮 %d %-11s 失败：%s' % (r + 1, n, str(e).splitlines()[0]))
                    continue
                for key, _p, _m, _d in SCENARIOS:
                    samples[n][key].append(parsed[key][_m])
                granularity.setdefault(n, set()).add(parsed['_clock_granularity_ns'])
                print('  轮 %d %-11s 完成' % (r + 1, n))
        all_sweep[senders] = {n: {s[0]: list(samples[n][s[0]]) for s in SCENARIOS} for n in names}
        # 每一档独立统计：样本不跨并发度混合（否则中位数会把不同并发度的值混在一起）
        for n in names:
            for s in SCENARIOS:
                samples[n][s[0]] = []

    load_after = system_load_avg()
    # 判定用**本底负载**（跑基准之前测的）：跑之后的 load 含基准自身的线程贡献，
    # 用它判定会把"自己把机器跑满"误当成"环境被别人占满"。
    # load_after 仍记录下来，供审计时判断测量期间是否有外部负载突然涌入。
    peak_load = load_before if load_before is not None else (load_after or 0.0)
    cores = os.cpu_count() or 4
    # 本底负载超过核数的 1.5 倍即认为机器被别的任务占满：此时不做可区分性判定
    load_ok = peak_load <= cores * 1.5
    if not load_ok:
        print('\nWARN 机器负载过高（1 分钟负载 %.1f，核数 %d）：本次只报告原始样本与离散度，'
              '\n     不判定跨框架可区分性——高负载下"排名"是噪声而不是信号。'
              % (peak_load, cores))

    report = {
        'scope': 'same-host-single-machine-session',
        'not_scale_acceptance': ['S1', 'S2', 'S3', 'S4', 'S5'],
        'rounds': args.rounds,
        'frameworks': names,
        'senders_levels': sweep_levels,
        'scenarios': {},
        'by_senders': {},
        'clock_granularity_ns': {n: sorted(v) for n, v in granularity.items()},
        'failures': failures,
        'host': {
            'os': os.uname().sysname,
            'release': os.uname().release,
            'machine': os.uname().machine,
            'cpu_count': os.cpu_count(),
        },
        'load': {'load_avg_1m_before': load_before, 'load_avg_1m_after': load_after,
                 'peak': peak_load, 'cores': cores, 'load_ok': load_ok},
    }

    for senders in sweep_levels:
        report['by_senders'][str(senders)] = analyze_level(all_sweep[senders], names, load_ok=load_ok)

    # 顶层 scenarios 取第一个并发度（单档时即全部），保持既有报告结构兼容
    report['scenarios'] = report['by_senders'][str(sweep_levels[0])]['scenarios']

    # 控制台摘要：每个并发度档位独立一节
    print('\n=== 汇总（中位数；括号内为样本相对波动 CV）===')
    for n in names:
        g = report['clock_granularity_ns'].get(n)
        if g:
            print('  %-11s 时钟分辨率=%s' % (n, '/'.join('%dns' % v for v in g)))
    for senders in sweep_levels:
        print('\n---- 扇出发送方数 = %d ----' % senders)
        level = report['by_senders'][str(senders)]
        for key, _p, metric, direction in SCENARIOS:
            e = level['scenarios'][key]
            print('\n[%s] 指标=%s（%s 越好）' % (key, metric, '越大' if direction == 'higher' else '越小'))
            for n in names:
                d = e['per_framework'].get(n)
                if not d:
                    continue
                cv = d.get('cv')
                cvtxt = ('CV=%.1f%%' % (cv * 100)) if cv is not None else '样本不足'
                print('  %-11s 中位数=%-14.3f %s  样本=%s' %
                      (n, d['median'], cvtxt, ','.join('%.3f' % v for v in d['samples'])))
            for pr in e['pairs']:
                print('    %s vs %s：%s（相对差距 %.1f%%）' %
                      (pr['a'], pr['b'], pr['note'], (pr['relative_gap'] or 0) * 100))

    if args.out:
        with open(args.out, 'w', encoding='utf-8') as f:
            json.dump(report, f, ensure_ascii=False, indent=2, sort_keys=True)
        print('\nINFO JSON 报告写入 %s' % args.out)
    if args.markdown:
        write_markdown(report, args.markdown)
        print('INFO Markdown 报告写入 %s' % args.markdown)

    insufficient = []
    for senders in sweep_levels:
        level = report['by_senders'][str(senders)]
        for n in names:
            for key, _p, _m, _d in SCENARIOS:
                if len(level['scenarios'][key]['per_framework'].get(n, {}).get('samples', [])) < 2:
                    insufficient.append('senders=%d %s/%s' % (senders, n, key))
    if failures:
        print('\nFAIL: 有框架运行失败：')
        for f in failures:
            print('  - %s' % f.splitlines()[0])
        return 1
    if insufficient:
        print('\nFAIL: 样本不足（少于 2 轮，无法标定噪声）：%s' % ','.join(insufficient))
        return 1
    print('\nPASS: 同环境对照完成（本机单机观测值，非跨环境性能承诺；不构成 S1–S5 规模验收）')
    return 0


def write_markdown(report, path):
    lines = ['# W17 同环境框架对照基准', '',
             '## 计时精度',
             '',
             '| 框架 | 时钟分辨率 |',
             '|---|---|']
    for n, g in sorted(report['clock_granularity_ns'].items()):
        lines.append('| %s | %s |' % (n, '/'.join('%d ns' % v for v in g)))
    lines += ['',
              '> 时延类场景（ping-pong / Ask）只在**大于各框架时钟分辨率**的量级上可比；',
              '> 小于最大分辨率的差距应视为不可分辨，而不是性能差异。', '']
    lines += ['',
             '- scope：%s' % report['scope'],
             '- 主机：%s %s %s，%d 逻辑核' % (report['host']['os'], report['host']['release'],
                                              report['host']['machine'], report['host']['cpu_count']),
             '- 轮次：%d（按轮次交替执行各框架，抵消机器负载漂移）' % report['rounds'],
             '- 扇出并发度档位：%s（20261212 §10.2 要求扫 1/4/16/可用核数）'
             % ', '.join(str(x) for x in report.get('senders_levels', [])),
             '- 说明：括号内为样本相对波动 CV；CV 不可用时样本不足。'
             '只有差距超出噪声带才判定可区分。',
             '- 本表是本机单机单次会话的观测值，**不是跨环境性能承诺**，也不构成 S1–S5 规模验收。',
             '']
    for senders, level in sorted(report.get('by_senders', {}).items(), key=lambda kv: int(kv[0])):
        lines.append('## 扇出发送方数 = %s' % senders)
        lines.append('')
        for key, entry in level['scenarios'].items():
            lines.append('### %s（%s，%s 越好）' % (key, entry['metric'],
                                                  '越大' if entry['direction'] == 'higher' else '越小'))
            lines.append('')
            lines.append('| 框架 | 中位数 | CV | 样本 |')
            lines.append('|---|---|---|---|')
            for n, d in entry['per_framework'].items():
                cv = d.get('cv')
                cvtxt = '%.1f%%' % (cv * 100) if cv is not None else '样本不足'
                lines.append('| %s | %.3f | %s | %s |' %
                             (n, d['median'], cvtxt, ', '.join('%.3f' % v for v in d['samples'])))
            lines.append('')
            lines.append('| 对比 | 相对差距 | 结论 |')
            lines.append('|---|---|---|')
            for pr in entry['pairs']:
                lines.append('| %s vs %s | %.1f%% | %s |' %
                             (pr['a'], pr['b'], (pr['relative_gap'] or 0) * 100, pr['note']))
            lines.append('')
    with open(path, 'w', encoding='utf-8') as f:
        f.write('\n'.join(lines) + '\n')


if __name__ == '__main__':
    sys.exit(main())
