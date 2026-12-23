set -eu
test "$WSL_DISTRO_NAME" = GO-MO-R1-LAB
test ! -e /mnt/d
cd /opt/gomo-p8
head -n -1 lambda2/p8/resident/probe_feed.sh >/tmp/runlab.sh
echo 'exec /opt/gomo/recovery/current/bin/python -B -u /root/paired.py' >>/tmp/runlab.sh
exec bash /tmp/runlab.sh
