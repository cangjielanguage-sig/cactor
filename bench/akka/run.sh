#!/usr/bin/env bash
# 运行 Akka 对比基准。需要 JDK 17+（使用源码直接运行，不需要 sbt/maven）。
#
# 用法：
#   bench/akka/run.sh [轮数，默认 3] [扇出发送方数，默认 8]
#   bench/akka/run.sh core [轮数，默认 3] [扇出发送方数，默认 8]
#       core 模式只跑跨框架对照用的场景 1–4，跳过退出码偶发非 0 的场景 5（远程 TCP）。
#
# 参数全部透传给 AkkaBench.java：之前只转发第一个参数（轮数），
# 扇出发送方数传不进去，20261212 §10.2 要求的并发度扫描在 Akka 侧做不了。
set -euo pipefail
cd "$(dirname "$0")"
./fetch-deps.sh > /dev/null
if [ "$#" -eq 0 ]; then
    exec java -cp "jars/*" AkkaBench.java 3
fi
exec java -cp "jars/*" AkkaBench.java "$@"
