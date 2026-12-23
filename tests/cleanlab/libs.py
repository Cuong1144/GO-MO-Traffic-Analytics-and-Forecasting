from send import transfer
transfer(['--dereference','etc/gomo/hadoop.env']+['usr/lib/x86_64-linux-gnu/'+n for n in ['libaio.so.1','libnuma.so.1','libevent_core-2.1.so.7','libevent_pthreads-2.1.so.7','libprotobuf-lite.so.23']])
