#!/usr/bin/env python3
"""W14 可恢复执行原语端到端验证：独立进程在多个切点终止后恢复对账。

流程（每个切点各自目录，独立进程）：
  1. `flow <dir> <cutpoint>`：从头执行到切点后进程退出（不再做任何提交，等价宿主在该点终止）；
  2. `status <dir>`：只读重放打印恢复后的状态（不派发动作）；
  3. `resume <dir>`：新进程重开 FileCommitStore / FileToolPort：只读重放 → 按幂等键 query 回执
     → 提交对账/完成事件 → 继续到终态；
  4. 断言：
     - 终态唯一（Completed / Cancelled），费用等式 `已消费 + 已预留 + 可用 == 总额` 成立；
     - 外部工具提交次数（submissions.log）：未执行切点恢复后重试 1 次；
       已执行切点恢复后不再重复提交（仍为 1 次）——不重复不可逆动作；
     - 审批等待切点恢复后仍为 WaitingApproval，再授予后继续；
     - 取消切点恢复后终态为 Cancelled。

退出码 0 全通过，1 失败。
"""
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
BIN = os.path.join(ROOT, 'target', 'release', 'bin', 'cactor_examples.w14_agent')


def runtime_lib_dirs():
    explicit = os.environ.get('CACTOR_RUNTIME_LIB_DIRS')
    if explicit:
        return explicit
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


def run(cmd, timeout=120):
    env = dict(os.environ)
    lib = runtime_lib_dirs()
    if lib:
        env['DYLD_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_LIBRARY_PATH', '')
        env['DYLD_FALLBACK_LIBRARY_PATH'] = lib + ':' + env.get('DYLD_FALLBACK_LIBRARY_PATH', '')
    proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env, timeout=timeout)
    return proc.returncode, proc.stdout


def find_line(text, prefix):
    for line in text.splitlines():
        if line.startswith(prefix):
            return line
    return None


def parse_kv(line):
    out = {}
    for part in line.split():
        if '=' in part:
            k, v = part.split('=', 1)
            out[k] = v
    return out


def submissions(dir, compensation=False):
    """读取 FileToolPort 的提交日志；compensation=False 只看工具（排除 comp| 幂等键）。"""
    path = os.path.join(dir, 'tools', 'submissions.log')
    if not os.path.exists(path):
        return []
    with open(path, encoding='utf-8') as f:
        lines = [ln.strip() for ln in f if ln.strip()]
    if compensation:
        return [ln for ln in lines if ln.startswith('comp|')]
    return [ln for ln in lines if not ln.startswith('comp|')]


def main():
    if not os.path.exists(BIN):
        print('找不到 %s，先执行：source tools/env.sh && cjpm build' % BIN, file=sys.stderr)
        return 1
    failures = []

    def expect_final(dir, state, tag):
        rc, out = run([BIN, 'resume', dir])
        if rc != 0:
            failures.append('%s: resume 退出码 %s：%s' % (tag, rc, out.strip()))
            return
        final = find_line(out, 'FINAL')
        if not final:
            failures.append('%s: 缺少 FINAL 行：%s' % (tag, out.strip()))
            return
        kv = parse_kv(final)
        if kv.get('state') != state:
            failures.append('%s: 期望终态 %s，实际 %s' % (tag, state, kv.get('state')))
        if kv.get('invariant') != 'true':
            failures.append('%s: 费用不变量不成立：%s' % (tag, final))
        if kv.get('total') != '100' or kv.get('consumed') != '55' or kv.get('available') != '45':
            failures.append('%s: 费用账本数值异常：%s' % (tag, final))
        if state == 'Completed' and kv.get('comps') != '1':
            failures.append('%s: 补偿未记录：%s' % (tag, final))
        if state == 'Completed' and kv.get('approvals') != '1':
            failures.append('%s: 审批未记录：%s' % (tag, final))
        print('OK  %s：恢复后 %s（%s）' % (tag, state, final))

    # 1. 创建后终止
    d = tempfile.mkdtemp(prefix='w14-create-')
    rc, out = run([BIN, 'flow', d, 'after-create'])
    cut = parse_kv(find_line(out, 'CUT') or '')
    if rc != 0 or cut.get('state') != 'Created':
        failures.append('after-create: 切点状态异常：%s' % out.strip())
    rc, out = run([BIN, 'status', d])
    st = parse_kv(find_line(out, 'STATUS') or '')
    if rc != 0 or st.get('state') != 'Created' or st.get('rev') != '1':
        failures.append('after-create: 只读重放状态异常：%s' % out.strip())
    else:
        print('OK  after-create：只读重放仍为 Created rev=1（无副作用重放）')
    expect_final(d, 'Completed', 'after-create')

    # 2. 预留后终止
    d = tempfile.mkdtemp(prefix='w14-reserve-')
    rc, out = run([BIN, 'flow', d, 'after-reserve'])
    cut = parse_kv(find_line(out, 'CUT') or '')
    if rc != 0 or cut.get('state') != 'Running' or cut.get('reserved') != '60' or cut.get('available') != '40':
        failures.append('after-reserve: 切点账本异常：%s' % out.strip())
    else:
        print('OK  after-reserve：切点总额 100 / 已预留 60 / 可用 40')
    expect_final(d, 'Completed', 'after-reserve')

    # 3. 工具请求已提交、外部未执行
    d = tempfile.mkdtemp(prefix='w14-toolreq-')
    rc, out = run([BIN, 'flow', d, 'after-tool-requested'])
    cut = parse_kv(find_line(out, 'CUT') or '')
    if rc != 0 or cut.get('state') != 'WaitingTool':
        failures.append('after-tool-requested: 切点状态异常：%s' % out.strip())
    if len(submissions(d)) != 0:
        failures.append('after-tool-requested: 切点不应已提交外部工具')
    rc, out = run([BIN, 'resume', d])
    report = parse_kv(find_line(out, 'REPORT') or '')
    if report.get('notExecuted') != '1' or report.get('executed') != '0':
        failures.append('after-tool-requested: 恢复报告异常：%s' % out.strip())
    else:
        print('OK  after-tool-requested：恢复查询为 NotExecuted（%s），允许新 attempt 重试' % (find_line(out, 'REPORT')))
    if len(submissions(d)) != 1:
        failures.append('after-tool-requested: 未执行效果重试后应只有 1 次外部提交，实际 %s' % submissions(d))
    final = parse_kv(find_line(out, 'FINAL') or '')
    if final.get('state') != 'Completed':
        failures.append('after-tool-requested: 恢复未完成：%s' % final)

    # 4. 外部已执行、本地未记账
    d = tempfile.mkdtemp(prefix='w14-toolexec-')
    rc, out = run([BIN, 'flow', d, 'after-tool-executed'])
    if len(submissions(d)) != 1:
        failures.append('after-tool-executed: 切点应已有 1 次外部提交，实际 %s' % submissions(d))
    rc, out = run([BIN, 'resume', d])
    report = parse_kv(find_line(out, 'REPORT') or '')
    if report.get('executed') != '1' or report.get('notExecuted') != '0':
        failures.append('after-tool-executed: 恢复报告异常：%s' % out.strip())
    if len(submissions(d)) != 1:
        failures.append('after-tool-executed: 恢复后不应重复提交已执行工具，实际 %s' % submissions(d))
    else:
        print('OK  after-tool-executed：恢复查询为 Executed，未重复提交（submissions=1）')
    final = parse_kv(find_line(out, 'FINAL') or '')
    if final.get('state') != 'Completed' or final.get('invariant') != 'true':
        failures.append('after-tool-executed: 恢复未完成：%s' % out.strip())

    # 5. 工具完成后终止
    d = tempfile.mkdtemp(prefix='w14-tooldone-')
    rc, out = run([BIN, 'flow', d, 'after-tool-completed'])
    expect_final(d, 'Completed', 'after-tool-completed')

    # 6. 审批等待期间终止
    d = tempfile.mkdtemp(prefix='w14-approval-')
    rc, out = run([BIN, 'flow', d, 'waiting-approval'])
    cut = parse_kv(find_line(out, 'CUT') or '')
    if rc != 0 or cut.get('state') != 'WaitingApproval':
        failures.append('waiting-approval: 切点状态异常：%s' % out.strip())
    else:
        print('OK  waiting-approval：切点状态 WaitingApproval')
    rc, out = run([BIN, 'status', d])
    st = parse_kv(find_line(out, 'STATUS') or '')
    if st.get('state') != 'WaitingApproval':
        failures.append('waiting-approval: 只读重放后应仍为 WaitingApproval：%s' % out.strip())
    else:
        print('OK  waiting-approval：重启只读重放仍为 WaitingApproval')
    expect_final(d, 'Completed', 'waiting-approval')

    # 7. 审批授予后终止
    d = tempfile.mkdtemp(prefix='w14-granted-')
    rc, out = run([BIN, 'flow', d, 'after-approval-granted'])
    cut = parse_kv(find_line(out, 'CUT') or '')
    if rc != 0 or cut.get('state') != 'Running':
        failures.append('after-approval-granted: 切点状态异常：%s' % out.strip())
    expect_final(d, 'Completed', 'after-approval-granted')

    # 8. 取消请求后终止
    d = tempfile.mkdtemp(prefix='w14-cancel-')
    rc, out = run([BIN, 'flow', d, 'after-cancel-requested'])
    cut = parse_kv(find_line(out, 'CUT') or '')
    if rc != 0 or cut.get('state') != 'Cancelling':
        failures.append('after-cancel-requested: 切点状态异常：%s' % out.strip())
    else:
        print('OK  after-cancel-requested：切点状态 Cancelling')
    expect_final(d, 'Cancelled', 'after-cancel-requested')

    # 9. 完整流程（无崩溃）
    d = tempfile.mkdtemp(prefix='w14-all-')
    rc, out = run([BIN, 'flow', d, 'all'])
    final = parse_kv(find_line(out, 'FINAL') or '')
    if rc != 0 or final.get('state') != 'Completed' or final.get('invariant') != 'true':
        failures.append('all: 完整流程失败：%s' % out.strip())
    elif len(submissions(d)) != 1:
        failures.append('all: 工具提交次数应为 1，实际 %s' % submissions(d))
    else:
        print('OK  all：完整流程 Completed，rev=%s，费用等式成立' % final.get('rev'))

    if failures:
        print('\nFAIL:')
        for f in failures:
            print('  - %s' % f)
        return 1
    print('\nPASS: W14 可恢复执行端到端全部通过')
    return 0


if __name__ == '__main__':
    sys.exit(main())
