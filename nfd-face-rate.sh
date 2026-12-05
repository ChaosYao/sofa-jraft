#!/bin/sh
# 采样 NFD 每条 face 的收发速率（KB/s）。在跑着 NFD 的宿主机上执行。
#
#   ./nfd-face-rate.sh         # 默认采样 10 秒
#   ./nfd-face-rate.sh 30      # 采样 30 秒
#
# 对比开/关缓存两轮时，看 leader sidecar 那条 face 的 out 值。
# 关缓存用:  nfdc cs config admit off serve off
# 开缓存用:  nfdc cs config admit on  serve on

INTERVAL="${1:-10}"

snap() {
    nfdc face list | sed -nE \
      's/.*faceid=([0-9]+).*in=\{[0-9]+i [0-9]+d [0-9]+n ([0-9]+)B\} out=\{[0-9]+i [0-9]+d [0-9]+n ([0-9]+)B\}.*/\1 \2 \3/p'
}

A=$(mktemp) || exit 1
B=$(mktemp) || exit 1
trap 'rm -f "$A" "$B"' EXIT

snap > "$A"
if [ ! -s "$A" ]; then
    echo "没解析出任何 face。先手动看一眼 nfdc face list 的计数器格式：" >&2
    nfdc face list >&2
    exit 1
fi

echo "采样 ${INTERVAL}s ..."
sleep "$INTERVAL"
snap > "$B"

join "$A" "$B" | awk -v t="$INTERVAL" '
    { printf "face %-6s  in %8.2f KB/s   out %8.2f KB/s\n", $1, ($4-$2)/t/1024, ($5-$3)/t/1024 }
'

echo
echo "--- CS 命中 ---"
nfdc status report 2>/dev/null | grep -A8 '^CS' || echo "(nfdc status report 无 CS 段)"
