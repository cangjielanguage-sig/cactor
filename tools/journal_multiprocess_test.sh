#!/usr/bin/env bash
# P1-20 / P1-21 真实多进程验证（计划 docs/plan/20261208.md）
#
# 背景：进程内版本号只覆盖本进程；两个真实 OS 进程共享同一日志目录时，
#   - P1-20："读最高序号 → 校验 → 写" 若不是原子的，两进程各写 seq=N+1 会让日志出现重复序号、
#            scanJournal 判损坏、该实体全部事件不可读；
#   - P1-21：压缩用 rename 替换 inode 后，另一进程持有的追加句柄仍指向被 unlink 的旧文件，
#            它随后的写入不可见（静默丢写）。
# 已实现 FileEventStore(crossProcessLock: true)：每次读写临界区持同目录文件锁（link(2) 原子创建 +
# 到期认领），并在锁内按"磁盘大小 + 删除水位"重载。本脚本用**真实的两个独立进程**做端到端验证，
# 补上 modules/tests 里"同进程双实例"用例覆盖不到的路径。
#
# 用法：tools/journal_multiprocess_test.sh   （需先在 workspace 根目录 cjpm build）
# 退出码：0 通过，1 失败。
set -uo pipefail
cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
source tools/env.sh

BIN=./target/release/bin/cactor_examples.journal_crash
if [[ ! -x "$BIN" ]]; then
    echo "找不到 $BIN，请先在 workspace 根目录执行 cjpm build"
    exit 1
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
status=0
fail() {
    echo "失败：$*"
    status=1
}
journal_bytes() {
    # 统计目录下所有 .journal 文件的字节数（压缩替换 inode 后文件会显著变小）
    local total=0 f
    for f in "$1"/*.journal; do
        [[ -e "$f" ]] || continue
        total=$(( total + $(wc -c < "$f") ))
    done
    echo "$total"
}
highest_of() {
    # 从 mp-verify 的输出里取"最高序号 N"
    sed -n 's/.*最高序号 \([0-9][0-9]*\).*/\1/p' "$1" | head -1
}

echo "=== 场景 A：两个真实进程并发写同一日志（P1-20） ==="
A="$work/a"
mkdir -p "$A"
PER_PROC=300
"$BIN" mp-append "$A" cart "$PER_PROC" a > "$work/a1.out" 2>&1 &
p1=$!
"$BIN" mp-append "$A" cart "$PER_PROC" b > "$work/a2.out" 2>&1 &
p2=$!
wait "$p1" || fail "进程 1 非零退出"
wait "$p2" || fail "进程 2 非零退出"
grep '^ACK cart ' "$work/a1.out" > "$work/a1.ack" || true
grep '^ACK cart ' "$work/a2.out" > "$work/a2.ack" || true
acked1=$(wc -l < "$work/a1.ack" | tr -d ' ')
acked2=$(wc -l < "$work/a2.ack" | tr -d ' ')
total_acked=$(( acked1 + acked2 ))
expected_total=$(( PER_PROC * 2 ))
[[ "$acked1" == "$PER_PROC" ]] || fail "进程 1 成功数 ${acked1} != ${PER_PROC}"
[[ "$acked2" == "$PER_PROC" ]] || fail "进程 2 成功数 ${acked2} != ${PER_PROC}"
[[ "$total_acked" == "$expected_total" ]] || fail "总成功数 ${total_acked} != ${expected_total}"

"$BIN" mp-verify "$A" cart "$work/a1.ack" 1 > "$work/va1.out" 2>&1 || fail "进程 1 ACK 校验未通过"
"$BIN" mp-verify "$A" cart "$work/a2.ack" 1 > "$work/va2.out" 2>&1 || fail "进程 2 ACK 校验未通过"
cat "$work/va1.out" "$work/va2.out"
h=$(highest_of "$work/va1.out")
[[ "$h" == "$expected_total" ]] || fail "最终最高序号 ${h} != ${expected_total}（每次成功应恰好推进一个序号，无重复、无跳号）"

echo "=== 场景 B：压缩替换 inode 与并发追加（P1-21） ==="
B="$work/b"
mkdir -p "$B"
BULK=3000
DELETED_TO=2900          # 保留 100 条，触发惰性压缩（live*2 < highest）
LIVE=400                 # 压缩进行中/之后继续追加的条数
payload="0123456789abcdefghij"
"$BIN" mp-bulk "$B" logs "$BULK" "$payload" > "$work/b_bulk.out" 2>&1 || fail "预填充失败"
pre_bytes=$(journal_bytes "$B")
# 压缩阈值 256 KiB：预填充必须超过它，否则压缩不会真正发生
if (( pre_bytes < 300000 )); then
    fail "预填充后日志只有 ${pre_bytes} 字节，未超过压缩阈值，场景无效"
fi

# 追加进程与压缩进程真实并发：先启动追加，稍等后在中途反复压缩（每次替换 inode）
"$BIN" mp-append "$B" logs "$LIVE" live > "$work/b_live.out" 2>&1 &
plive=$!
for round in 1 2 3; do
    sleep 0.05
    "$BIN" mp-compact "$B" logs $(( DELETED_TO + round * 10 )) > "$work/b_compact${round}.out" 2>&1 \
        || fail "第 ${round} 次压缩失败"
done
wait "$plive" || fail "追加进程非零退出"
grep '^ACK logs ' "$work/b_live.out" > "$work/b_live.ack" || true
live_acked=$(wc -l < "$work/b_live.ack" | tr -d ' ')
[[ "$live_acked" == "$LIVE" ]] || fail "并发追加成功数 ${live_acked} != ${LIVE}"

# 校验点 1：压缩期间追加的消息一条不丢、序号连续、内容对应（旧实现会写进被 unlink 的旧 inode 而丢写）
from=$(( DELETED_TO + 30 + 1 ))   # 第 3 次压缩把删除水位推进到 DELETED_TO+30
"$BIN" mp-verify "$B" logs "$work/b_live.ack" "$from" > "$work/vb.out" 2>&1 \
    || fail "压缩后并发追加校验未通过（可能写进了被替换的旧 inode）"
cat "$work/vb.out"
h=$(highest_of "$work/vb.out")
expected_high=$(( BULK + LIVE ))
[[ "$h" == "$expected_high" ]] || fail "最终最高序号 ${h} != ${expected_high}"

# 校验点 2：压缩确实替换了文件（已删除 2900/3000 条，重写后文件应显著小于预填充）
post_bytes=$(journal_bytes "$B")
if (( post_bytes >= pre_bytes )); then
    fail "压缩后日志 ${post_bytes} 字节未小于预填充 ${pre_bytes} 字节，压缩未生效"
fi
echo "压缩前 ${pre_bytes} 字节，压缩并追加后 ${post_bytes} 字节"

if [[ $status -eq 0 ]]; then
    echo "=== 多进程日志验证通过（P1-20 并发写无损坏/P1-21 压缩并发不丢写） ==="
else
    echo "=== 多进程日志验证失败 ==="
fi
exit $status
