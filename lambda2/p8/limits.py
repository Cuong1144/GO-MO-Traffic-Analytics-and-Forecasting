"""Offline checks only. No client, administrative action or approval path."""
from math import isfinite


def require(condition,message):
    if not condition:
        raise ValueError(message)


def number(value):
    return type(value) in (int,float) and isfinite(value) and value>=0


def recovery(rows,expected,*,pause_s,restart_s,reserve_s):
    """Use measured conservative rates per partition, including arrivals while offline."""
    require(all(number(v) for v in (pause_s,restart_s,reserve_s)) and reserve_s>0,"time budget")
    require(expected and len(rows)==len(set(expected))==len(expected),"partition count")
    seen = {}
    for row in rows:
        key = (row["group"],row["partition"])
        require(key in expected and key not in seen,"wrong or duplicate partition")
        require(type(key[1]) is int and key[1]>=0,"partition")
        begin,n,end = (row[k] for k in ("begin","next","end"))
        require(all(type(v) is int for v in (begin,n,end)) and 0<=begin<=n<=end,"offset gap")
        arrival,service,age,ttl,used,limit,rate = (row[k] for k in
            ("arrival_rps","service_rps","oldest_age_s","ttl_s","retained_bytes","limit_bytes","write_Bps"))
        require(all(number(v) for v in (arrival,service,age,ttl,used,limit,rate)) and
                service>arrival and ttl>age and limit>used and (rate or not arrival),"unsafe rates or retention")
        offline = pause_s+restart_s
        catchup = (end-n+arrival*offline)/(service-arrival)
        budget = min(ttl-age,(limit-used)/rate) if rate else ttl-age
        remaining = budget-offline-catchup-reserve_s
        require(isfinite(remaining) and remaining>0,"insufficient retention "+str(key))
        seen[key] = dict(group=key[0],partition=key[1],catchup_s=catchup,margin_s=remaining)
    return min(seen.values(),key=lambda x:x["margin_s"])


def observation(cut,samples,max_gap_s):
    """Review only measured post-cut data. Caller supplies the agreed sampling gap."""
    require(number(cut) and number(max_gap_s) and max_gap_s>0 and samples,"missing observation")
    prior = cut
    high = False
    midnight = False
    stream = samples[0]["stream"]
    require(isinstance(stream,str) and stream.strip(),"missing stream")
    for i,row in enumerate(samples):
        t = row["at"]
        require(number(t) and t>=cut and (not i or t>prior)
                and t-prior<=max_gap_s,"observation gap or order")
        require(row["stream"]==stream and row["cut"]==cut and row["healthy"] is True and row["fallback_verified"] is True
                and row["mode"]=="wall" and row["scope"]=="whole_stream","unsafe observation")
        high |= row["high_load"] is True
        midnight |= row["madrid_rollover_verified"] is True
        prior = t
    require(prior-samples[0]["at"]>=7*86400 and high and midnight,"incomplete week or missing coverage")
    return dict(observed_s=prior-samples[0]["at"],samples=len(samples),promote=False)


def expiry(rows,scope,now):
    """Count exceptions to an expiry policy, without accessing stores or returning deletion targets."""
    require(number(now) and isinstance(scope,str) and scope.strip() and rows,"missing scope")
    counts = {}
    for row in rows:
        if row.get("stream")!=scope or row.get("kind")!="temporary":
            reason = "out_of_scope_or_history"
        elif row.get("verified") is not True or row.get("backup_verified") is not True:
            reason = "unverified"
        elif any(row.get(k) is not False for k in ("pending","retry","open_window","fallback_needed")):
            reason = "in_use_or_unknown"
        elif not number(row.get("dedup_until")) or row["dedup_until"]>=now:
            reason = "dedup_protected"
        elif not number(row.get("expires")) or row["expires"]>=now:
            reason = "not_expired"
        else:
            reason = "manual_review"
        counts[reason] = counts.get(reason,0)+1
    return dict(counts=counts,delete=False)


def one_change(before,after):
    require(before.keys()==after.keys() and len(before)>0,"inconsistent configuration")
    keys = [k for k in before if before[k]!=after[k]]
    require(len(keys)==1,"exactly one change")
    require(keys[0] in {"batch.num.messages","compression.type","orc_files","cpu_quota","memory_max",
                         "expiry_dry_run"},"worker or unsafe setting")
    value = after[keys[0]]
    if keys[0]=="expiry_dry_run":
        require(value is True,"simulation only")
    elif keys[0]=="compression.type":
        require(value in ("none","lz4","snappy","gzip","zstd"),"codec")
    else:
        require(number(value) and value>0,"invalid factor")
    return keys[0]
