#!/bin/sh
# Usage: cpu-busy.sh <cpu list, for example 0-3,8> [seconds, default 2]
#
# Prints how busy the listed CPUs were over the next few seconds, as a
# percentage of their combined time. It reads /proc/stat, so it counts the
# kernel's network processing on those CPUs as well as the processes on them.
# `docker stats` leaves that out, and for a server sending thousands of small
# frames it is a large part of the work.
cpus=${1:?usage: cpu-busy.sh <cpu list> [seconds]}
seconds=${2:-2}

sample() {
  awk -v list="$cpus" '
    BEGIN {
      count = split(list, parts, ",")
      for (i = 1; i <= count; i++) {
        if (split(parts[i], range, "-") == 2) {
          for (cpu = range[1]; cpu <= range[2]; cpu++) wanted["cpu" cpu] = 1
        } else {
          wanted["cpu" parts[i]] = 1
        }
      }
    }
    ($1 in wanted) {
      # Fields: user nice system idle iowait irq softirq steal.
      idle += $5 + $6
      for (i = 2; i <= 9; i++) total += $i
    }
    END { print idle, total }
  ' /proc/stat
}

before=$(sample)
sleep "$seconds"
after=$(sample)
echo "$before $after" | awk '{
  idle = $3 - $1; total = $4 - $2
  if (total <= 0) { print 0; exit }
  printf "%.0f\n", 100 * (1 - idle / total)
}'
