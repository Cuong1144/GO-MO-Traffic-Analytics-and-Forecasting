-- Input contains two isolated scopes. t is a UTC minute, never a Madrid wall key.
CREATE EXTERNAL TABLE {src} (
 scope_id string, sensor_id int, t bigint, stamp string, flow int, occ int, speed int,
 lim int, err string, bits string, matched boolean, model_rate decimal(18,6), model_occ decimal(18,6)
) STORED AS ORC LOCATION '{path}/input';

CREATE EXTERNAL TABLE {dst} (
 scope_id string,sid int,t bigint,stamp string,flow int,occ int,speed int,lim int,err string,bits string,
 rate decimal(18,6),occupancy decimal(18,6),rs string,os string,ss string,prev decimal(18,6),
 prev_src string,delta decimal(19,6),eligible int,signal int
) STORED AS ORC LOCATION '{path}/samples';

WITH chosen AS (
 SELECT *,coalesce(model_rate,if(err is null or err in ('N','E'),flow,null)) as rate,
          coalesce(model_occ,if(err is null or err in ('N','E'),occ,null)) as occupancy
 FROM {src}
), tagged AS (
 SELECT *,
 case when model_rate is not null then 'model_recovered' when rate is null then 'missing'
      when substr(bits,1,1)='1' then 'source_interpolated' else 'original' end rs,
 case when model_occ is not null then 'model_recovered' when occupancy is null then 'missing'
      when substr(bits,2,1)='1' then 'source_interpolated' else 'original' end os,
 case when speed is null or err='S' then 'missing'
      when substr(bits,3,1)='1' then 'source_interpolated' else 'original' end ss
 FROM chosen
), lagged AS (
 SELECT *,lag(t) over w as pt,lag(rate) over w as pr,lag(rs) over w as ps,
 if(matched and err='N' and bits in ('0','000','100') and os='original' and ss='original'
    and speed>0 and lim>0,1,0) as eligible
 FROM tagged WINDOW w AS (PARTITION BY scope_id,sensor_id ORDER BY t)
), gated AS (
 SELECT *,if(rate is not null and pt=t-15,pr,null) as prev FROM lagged
)
INSERT INTO TABLE {dst}
SELECT scope_id,sensor_id,t,stamp,flow,occ,speed,lim,err,bits,rate,occupancy,rs,os,ss,
 prev,if(prev is not null,ps,null),rate-prev,eligible,
 if(eligible=1 and occupancy>=25 and 2*speed<=lim,1,0)
FROM gated;

SELECT 'traffic_variation',scope_id,sid,stamp,rate,prev,delta,
 if(prev<>0,100.0*cast(delta as double)/cast(prev as double),null),rs,prev_src,err,bits FROM {dst};

SELECT 'traffic_levels',scope_id,sid,stamp,coalesce(occupancy,occ),
 case when occupancy is null then 'UNKNOWN' when occupancy<10 then 'LOW'
      when occupancy<25 then 'MODERATE' else 'HIGH' end,speed,lim,
 case when signal=1 then 'SIGNAL' when eligible=1 then 'NO_SIGNAL' else 'INSUFFICIENT_DATA' end,
 os,ss,err,bits FROM {dst};

SELECT 'anomalies',scope_id,sid,stamp,rate,occ,delta,err,bits,
 concat_ws(',',if(flow is null,'MISSING_INTENSITY',null),if(occ is null,'MISSING_OCCUPANCY',null),
 case when err='S' then 'SOURCE_ERROR' when err='E' then 'LOW_QUALITY_SOURCE' end,
 if(abs(delta)>=1000 and 2*abs(delta)>=prev,'SHARP_CHANGE',null))
FROM {dst}
WHERE flow is null or occ is null or err in ('S','E') or (abs(delta)>=1000 and 2*abs(delta)>=prev);

SELECT 'sensor_groups',scope_id,sid,count(*),count(rate),count(occupancy),sum(eligible),sum(signal)
FROM {dst} GROUP BY scope_id,sid;

WITH islands AS (
 SELECT *,t-15*row_number() over(partition by scope_id,sid order by t) as block_id
 FROM {dst} WHERE signal=1
)
SELECT 'congestion',scope_id,sid,min(stamp),max(t)+15,count(*),count(*)*15,
 avg(cast(occupancy as double)),avg(speed)
FROM islands GROUP BY scope_id,sid,block_id HAVING count(*)>=2;

SELECT 'coverage',scope_id,coalesce(cast(t div 60 as string),'DAY'),metric,count(*),
 sum(if(origin='original',1,0)),sum(if(origin='source_interpolated',1,0)),
 sum(if(origin='model_recovered',1,0)),sum(if(origin='missing',1,0)),
 sum(val),if(count(val)>0,sum(if(origin='model_recovered',val,0)),null)
FROM {dst} lateral view stack(3,'traffic_intensity',rs,rate,'sensor_occupancy',os,occupancy,
 'avg_speed',ss,if(ss='missing',cast(null as decimal(18,6)),cast(speed as decimal(18,6)))) x as metric,origin,val
GROUP BY scope_id,t div 60,metric GROUPING SETS ((scope_id,t div 60,metric),(scope_id,metric));
