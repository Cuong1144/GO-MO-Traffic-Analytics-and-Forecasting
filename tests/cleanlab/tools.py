from send import transfer,send
send("tests/runtime/lab/traffic.csv","/root/traffic.csv")
transfer(['--exclude=logs','--exclude=*.jks','--exclude=cacerts','--exclude=*.key','--exclude=*.pem','opt/gomo/kafka','opt/gomo/kafka_2.13-4.4.0','usr/lib/jvm/java-17-openjdk-amd64','etc/java-17-openjdk','usr/lib/jvm/java-8-openjdk-amd64','etc/java-8-openjdk','opt/gomo/pig','opt/gomo/hadoop','opt/gomo/tez'])
