#!/bin/sh
# Every 5 s, one TSV line on the worker: its cgroup's memory, its RSS, and its Go and
# sticky cache metrics.
out=$1
G=/sys/fs/cgroup/worker
printf 'time\tcg_current_mib\tcg_peak_mib\tcg_anon_mib\toom_kill\trss_mib\theap_inuse_mib\theap_alloc_mib\tstack_inuse_mib\tgo_sys_mib\tnext_gc_mib\tgoroutines\tcache_size\tevictions\tgc_count\tcpu_s\n' > "$out"
while :; do
  pid=$(pgrep -f '^/[^ ]*/kagent-workflows worker' | head -1)
  addr=""
  [ -n "$pid" ] && addr=$(tr '\0' ' ' < /proc/$pid/cmdline | sed -n 's/.*--metrics-addr \([^ ]*\).*/\1/p')
  m=""
  [ -n "$addr" ] && m=$(curl -s --max-time 4 "http://$addr/metrics")
  v() { echo "$m" | awk -v k="$1" 'index($0,k)==1 {s+=$NF} END {printf "%.1f", s/1048576}'; }
  n() { echo "$m" | awk -v k="$1" 'index($0,k)==1 {s+=$NF} END {printf "%.0f", s}'; }
  # Each workflow type's series holds the whole cache's size when that type last ran.
  max() { echo "$m" | awk -v k="$1" 'index($0,k)==1 && $NF>s {s=$NF} END {printf "%.0f", s}'; }
  mib() { awk '{printf "%.1f", $1/1048576}'; }
  rss=$(awk '/VmRSS/ {printf "%.1f", $2/1024}' /proc/$pid/status 2>/dev/null)
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$(date +%T)" \
    "$(mib < $G/memory.current)" "$(mib < $G/memory.peak)" "$(awk '$1=="anon" {print $2}' $G/memory.stat | mib)" "$(awk '$1=="oom_kill" {print $2}' $G/memory.events)" "$rss" \
    "$(v 'go_memstats_heap_inuse_bytes ')" "$(v 'go_memstats_heap_alloc_bytes ')" "$(v 'go_memstats_stack_inuse_bytes ')" \
    "$(v 'go_memstats_sys_bytes ')" "$(v 'go_memstats_next_gc_bytes ')" "$(n 'go_goroutines ')" \
    "$(max 'temporal_sticky_cache_size{')" "$(n 'temporal_sticky_cache_forced_eviction_total{')" "$(n 'go_gc_duration_seconds_count ')" "$(n 'process_cpu_seconds_total ')" >> "$out"
  sleep 5
done
