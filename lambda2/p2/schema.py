"""Only published rows are visible to the M11 API account."""
import os
import secrets
import pymysql
from .common import STATE, guard, previous, passed, require

NAME = "gomo_serving_v2"
SOCKET = "/var/run/mysqld/mysqld.sock"
ROLES = {"read":("gomo_v2_api",4),"load":("gomo_v2_import",2)}
TABLES = {
    "stream_source": ("stream source","stream",""),
    "forecast_stream": ("id stream","id",""),
    "w3_progress": ("stream summary","stream",""),
    "verified_hour": ("stream start version summary direct","stream start","UNIQUE(gen,version,start)"),
    "minute_batch": ("revision stream event day checksum marker summary","stream event",
                     "UNIQUE(gen,marker),UNIQUE(gen,revision)"),
    "observation": ("stream event sid flow occupancy speed","stream sid event","INDEX(gen,stream,event)"),
    "observed_total": ("stream day sid samples flow_sum flow_n occupancy_sum occupancy_n speed_sum speed_n",
                       "stream day sid",""),
    "forecast_release": ("id marker origin clean_as_of ready_at published_at summary","id",
                         "UNIQUE(gen,marker),INDEX(gen,origin,clean_as_of,ready_at,id)"),
    "m16_release": ("branch id total received manifest done sequence_no","branch id",""),
    "forecast_point": ("id sid horizon target flow occupancy","id sid horizon","INDEX(gen,id,horizon)"),
    "forecast_horizon": ("id horizon target sensors flow_mean flow_min flow_max occupancy_mean occupancy_min occupancy_max",
                         "id horizon",""),
    "forecast_alias": ("legacy_id id stream source","legacy_id","UNIQUE(gen,id)"),
    "stream_owner": ("stream kind source","stream kind",""),
    "correction": ("version previous late_id created reason payload","version","UNIQUE(gen,previous)"),
}


def columns(table):
    return TABLES[table][0].split()


def quoted(names):
    return ",".join("\x60"+k+"\x60" for k in names)


def datatype(table,k):
    if k in ("summary","payload","reason","direct"):
        return "LONGTEXT"+(" NULL" if k=="direct" else " NOT NULL")
    if k in ("flow","occupancy","speed"):
        return "INT NULL" if table=="observation" else "DOUBLE NOT NULL"
    if k.endswith(("_mean","_min","_max")):
        return "DOUBLE NOT NULL"
    if k in ("stream","marker","branch","kind","source","day","event","start","target","origin",
             "clean_as_of","ready_at","published_at","id","legacy_id","checksum","version","previous","late_id"):
        size = {"stream":96,"marker":512}.get(k,64)
        return f"VARCHAR({size}) CHARACTER SET ascii COLLATE ascii_bin "+("NULL" if k=="previous" else "NOT NULL")
    return "BIGINT NOT NULL"


def connect(role,password=None):
    return pymysql.connect(unix_socket=SOCKET,user=ROLES[role][0],password=password or (STATE/(role+".secret")).read_text(),
        database=NAME,charset="utf8mb4",connect_timeout=4,read_timeout=90,write_timeout=60,
        autocommit=True,init_command="SET SESSION innodb_lock_wait_timeout=5")


def setup():
    guard()
    previous("02-catalog")
    with pymysql.connect(unix_socket=SOCKET,user="root",autocommit=True) as db, db.cursor() as c:
        c.execute("SELECT @@port,@@version")
        port,version=c.fetchone()
        require(port==13306,"Wrong MySQL instance")
        c.execute("SELECT SCHEMA_NAME FROM information_schema.schemata WHERE SCHEMA_NAME=%s",(NAME,))
        if not c.fetchone():
            c.execute("SELECT User FROM mysql.user WHERE User IN (%s,%s)",tuple(r[0] for r in ROLES.values()))
            require(not c.fetchall(),"Role collision")
            c.execute(f"CREATE DATABASE {NAME} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
            (STATE/"schema.owner").write_text(NAME)
        require((STATE/"schema.owner").read_text()==NAME,"Refuse foreign schema")
        c.execute("USE "+NAME)
        c.execute("""CREATE TABLE IF NOT EXISTS generations(
            gen BIGINT AUTO_INCREMENT PRIMARY KEY,cut LONGTEXT NOT NULL,
            stage VARCHAR(20) NOT NULL, created TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6)) ENGINE=InnoDB""")
        c.execute("""CREATE TABLE IF NOT EXISTS publication(
            slot TINYINT PRIMARY KEY, gen BIGINT NOT NULL, published TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6),
            FOREIGN KEY(gen) REFERENCES generations(gen), CHECK (slot=1)) ENGINE=InnoDB""")
        for table,(_,keys,index) in TABLES.items():
            fields = ",".join(f"\x60{k}\x60 {datatype(table,k)}" for k in columns(table))
            suffix = ","+index if index else ""
            c.execute(f"CREATE TABLE IF NOT EXISTS d_{table}(gen BIGINT NOT NULL,{fields},"
                      f"PRIMARY KEY(gen,{quoted(keys.split())}){suffix},"
                      "FOREIGN KEY(gen) REFERENCES generations(gen)) ENGINE=InnoDB")
            c.execute("SELECT 1 FROM information_schema.views WHERE table_schema=%s AND table_name=%s",(NAME,table))
            if not c.fetchone():
                c.execute(f"CREATE VIEW {table} AS SELECT {quoted(columns(table))} "
                          f"FROM d_{table} JOIN publication USING(gen) WHERE slot=1")
        for role,(user,limit) in ROLES.items():
            secret = STATE/(role+".secret")
            if not secret.exists():
                with secret.open("x") as f:
                    os.fchmod(f.fileno(),0o600)
                    f.write(secrets.token_urlsafe(32))
            c.execute("CREATE USER IF NOT EXISTS %s@'localhost' IDENTIFIED BY %s WITH MAX_USER_CONNECTIONS %s",
                      (user,secret.read_text(),limit))
            if role=="load":
                c.execute(f"GRANT SELECT,INSERT ON {NAME}.* TO %s@'localhost'",(user,))
                for table in ("generations","publication"):
                    c.execute(f"GRANT UPDATE ON {NAME}.{table} TO %s@'localhost'",(user,))
            else:
                for table in (*TABLES,"publication"):
                    c.execute(f"GRANT SELECT ON {NAME}.{table} TO %s@'localhost'",(user,))
            c.execute("SELECT max_user_connections FROM mysql.user WHERE User=%s AND Host='localhost'",(user,))
            require(c.fetchone()[0]==limit,"Connection cap")
        c.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=%s AND ENGINE='InnoDB'",(NAME,))
        require(c.fetchone()[0]==len(TABLES)+2,"Storage engine")
    denied=[]
    for role in ROLES:
        with connect(role) as con, con.cursor() as c:
            forbidden = ["SELECT 1 FROM gomo_metastore.VERSION LIMIT 0",
                         "SELECT 1 FROM gomo_sensors.traffic_sensors LIMIT 0"]
            if role=="read":
                c.execute("SELECT * FROM publication")
                forbidden += ["UPDATE publication SET gen=gen WHERE 0","SELECT 1 FROM d_forecast_point LIMIT 0"]
            for query in forbidden:
                try:
                    c.execute(query)
                except pymysql.MySQLError as exc:
                    require(exc.args[0] in (1044,1142),repr(exc))
                    denied.append([role,query])
                else:
                    raise ValueError("Excess permission")
    passed("03-schema",database=NAME,mysql=version,tables=len(TABLES)+2,views=len(TABLES),
           caps=ROLES,blocked=denied)


if __name__=="__main__":
    setup()
