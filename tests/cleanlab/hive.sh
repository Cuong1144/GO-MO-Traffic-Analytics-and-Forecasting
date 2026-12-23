set -eu
[[ $WSL_DISTRO_NAME == GO-MO-R1-LAB && ! -e /mnt/d && $(ls /sys/class/net) == lo ]]
cd /root
export JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=2
python3 -B hive_setup.py > /root/hive-init.log 2>&1 || { grep -Ei "Exception|Error|failed|permission denied|not found|no such file" /root/hive-init.log | tail -10 | cut -c1-180; exit 1; }
echo HIVE_SETUP_OK
