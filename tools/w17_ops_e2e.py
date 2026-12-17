#!/usr/bin/env python3
"""W17 运营原语端到端验证：独立进程自检 + 依赖边界 + 同环境基准对比（本地测量）。

流程：
  1. 独立进程运行 `cactor_examples.w17_ops`：有界基数指标/租户分桶（不泄漏原始 tenant）、
     脱敏 Trace 采样（错误/慢必采、提示/令牌摘要化）、组件独立健康与证书到期、伸缩信号
     （下游饱和禁止扩容、缩容要求排空）、发布清单核对。断言 METRICS/TRACE/HEALTH/SCALE/RELEASE/通过；
  2. 两次运行输出逐字一致（确定性）；另以 `calibrate` 模式校验校准 API 实际 Autoscaler 决策；
  3. 依赖边界：cactor_ops 只依赖 foundation，不 import stdx/remote/cluster/platform/agent/adapters/tasks；
     不包含指标服务端/云自动伸缩 SDK/外部 tracing 导出；
  4. 运行 ops 单元测试二进制：全部通过、零失败（当前 19 例，含校准 6 例）；
  5. 同环境本地基准对比（`typed_spawn_bench` 或 `scale_test` 若可用）：报告本机基线数值，
     不宣称 72 小时 S3 规模验证通过（W17 的 S3/S4 规模条件仍为未验证边界）。
"""
import os
import re
import subprocess
import sys

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w17_ops')
UNIT = os.path.join(ROOT, 'target', 'release', 'unittest_bin', 'cactor_tests.unit.ops')
BENCH = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.typed_spawn_bench')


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


def run(cmd, timeout=180):
    env = dict(os.environ)
    lib = runtime_lib_dirs()
    if lib:
        env['DYLD_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_LIBRARY_PATH', '')
        env['DYLD_FALLBACK_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_FALLBACK_LIBRARY_PATH', '')
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env, timeout=timeout)
    return proc.returncode, proc.stdout


def main():
    failures = []
    if not os.path.exists(BIN):
        print('找不到 %s，先执行：source tools/env.sh && cjpm build' % BIN, file=sys.stderr)
        return 1

    outputs = []
    for i in range(2):
        rc, out = run([BIN])
        outputs.append(out)
        if rc != 0:
            failures.append('w17_ops 运行失败 rc=%s out=%s' % (rc, out.strip()))
            break
        for tag in ('METRICS ', 'TRACE ', 'HEALTH ', 'SCALE ', 'CTRL ', 'RECORD ', 'RELEASE ', 'w17_ops：通过'):
            if tag not in out:
                failures.append('输出缺少 %s：%s' % (tag, out.strip()))
        for expect in ('tenantNoLeak=true', 'promptRedacted=true', 'saturatedBlocked=true', 'drainFirst=true', 'warmingBlocked=true', 'crossTrustRejected=true'):
            if expect not in out:
                failures.append('输出缺少断言 %s：%s' % (expect, out.strip()))
        if i == 0 and not failures:
            print('OK  w17_ops 独立进程自检通过（指标/租户分桶/脱敏 trace/健康/伸缩/预热排空/指标-trace 关联/发布清单）')
    if len(outputs) == 2 and outputs[0] != outputs[1]:
        failures.append('两次运行输出不一致（非确定性）')
    elif len(outputs) == 2:
        print('OK  两次独立进程输出逐字一致（确定性）')

    # 校准模式：真实样本注入后由 Cangjie Autoscaler 直接给出四类决策
    rc, out = run([BIN, 'calibrate', '1.2', '0.5', '80,82,78,81', '150,160,155,170'])
    if rc != 0 or 'CALIBRATE ' not in out or 'separationOk=true' not in out or \
            'baselineNoChange=true' not in out or 'overloadScaleOut=true' not in out or \
            'lowScaleIn=true' not in out or 'saturatedBlocked=true' not in out:
        failures.append('校准模式输出异常 rc=%s out=%s' % (rc, out.strip()[-500:]))
    else:
        print('OK  校准模式实际 Autoscaler 决策通过（基线不扩/过载扩容/低负载排空缩容/饱和禁扩）')

    # 依赖边界
    toml = open(os.path.join(ROOT, 'modules', 'ops', 'cjpm.toml'), encoding='utf-8').read()
    dep_section = False
    for raw in toml.splitlines():
        line = raw.strip()
        if line.startswith('['):
            dep_section = line == '[dependencies]'
            continue
        if not dep_section or not line or line.startswith('#'):
            continue
        name = line.split('=')[0].strip()
        if name != 'cactor_foundation':
            failures.append('ops 不应声明依赖 %s：%s' % (name, line))
    for dp, _, files in os.walk(os.path.join(ROOT, 'modules', 'ops', 'src')):
        for f in files:
            if not f.endswith('.cj'):
                continue
            text = open(os.path.join(dp, f), encoding='utf-8').read()
            for line in text.splitlines():
                s = line.strip()
                if s.startswith('import ') and any(x in s for x in ('stdx', 'cactor_remote', 'cactor_cluster',
                                                                  'cactor_platform', 'cactor_agent',
                                                                  'cactor_adapters', 'cactor_tasks')):
                    failures.append('ops 不应 import %s（%s）' % (s, f))
    if not any('ops ' in f or 'ops/' in f for f in failures):
        print('OK  ops 依赖边界正确（仅 foundation；无 stdx/remote/cluster/云 SDK）')

    if os.path.exists(UNIT):
        rc, out = run([UNIT])
        clean = re.sub(r'\x1b\[[0-9;]*m', '', out)
        m = re.search(r'Summary:\s*TOTAL:\s*(\d+)', clean)
        total = int(m.group(1)) if m else 0
        if rc != 0 or 'FAILED: 0' not in clean or 'ERROR: 0' not in clean or total < 19:
            failures.append('ops 单元测试失败：%s' % out.strip()[-500:])
        else:
            print('OK  ops 单元测试全过（%d 例，含校准 6 例）' % total)
    else:
        failures.append('缺少 ops 测试二进制（cjpm test --no-run 后应存在）')

    # 可选本地冒烟基准（非规模验收，仅记录本机数值）
    if os.path.exists(BENCH):
        rc, out = run([BENCH, '2000', '2'], timeout=300)
        m = re.search(r'(\d+)\s*msg/s', out)
        if rc == 0 and m:
            print('INFO 本机 typed_spawn_bench 冒烟：%s msg/s（仅参考，不构成 S3/规模验证）' % m.group(1))
        else:
            print('INFO typed_spawn_bench 未产出可读数值（跳过，不判失败）')

    if failures:
        print('\nFAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    print('PASS: W17 运营原语端到端全部通过（S3 72 小时/大规模容量验证未做，见计划边界）')
    return 0


if __name__ == '__main__':
    sys.exit(main())
