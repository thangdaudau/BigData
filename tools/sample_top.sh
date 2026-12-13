#!/usr/bin/env bash
# Ghi CPU và bộ nhớ của từng Pod trong namespace fraud mỗi 60 giây, nối vào file $1.
# Mỗi dòng: <giờ UTC> <Pod> <CPU> <bộ nhớ>. Chạy lại thì ghi tiếp vào file cũ.
# Cần KUBECONFIG trỏ tới cụm; metrics-server có sẵn trong k3s.
out=${1:?cách dùng: tools/sample_top.sh <file log>}
while true; do
  ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  kubectl top pods -n fraud --no-headers 2>/dev/null | awk -v ts="$ts" '{print ts, $1, $2, $3}' >> "$out"
  sleep 60
done
