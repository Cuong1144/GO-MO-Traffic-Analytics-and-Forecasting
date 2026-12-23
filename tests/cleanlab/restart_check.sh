set -euo pipefail
test "$WSL_DISTRO_NAME" = GO-MO-R1-LAB
for attempt in 1 2; do
 if [ "$attempt" = 2 ]; then systemctl restart gomo-p8-serve; fi
 for i in $(seq 1 50); do
  if ip netns exec r1isolated python3 -B /opt/gomo-p8/lambda2/p8/resident/inspect_service.py 2>/dev/null; then break; fi
  if [ "$i" = 50 ]; then exit 1; fi
  sleep 2
 done
 test "$(systemctl list-units 'gomo-p8-slot-*' --no-legend --state=running | wc -l)" -eq 1
 systemctl list-units 'gomo-p8-slot-*' --no-legend --state=running
done
