insert overwrite table ads.ads_trade_dashboard_1d partition(dt='${biz_dt}')
-- daily metrics from DWS
select 'gmv', cast(coalesce(sum(pay_amount), 0) as decimal(38,6))
from dws.dws_trade_user_1d
where dt = '${biz_dt}'
union all
select 'pay_user_cnt', cast(count(distinct user_id) as decimal(38,6))
from dws.dws_trade_user_1d
where dt = '${biz_dt}'
union all
-- cumulative metrics from DWT
select 'total_gmv', cast(coalesce(sum(total_pay_amount), 0) as decimal(38,6))
from dwt.dwt_trade_user_td
where dt = '${biz_dt}'
union all
select 'total_user_cnt', cast(count(distinct user_id) as decimal(38,6))
from dwt.dwt_trade_user_td
where dt = '${biz_dt}'
union all
select 'avg_order_per_user', cast(cast(sum(total_order_cnt) as decimal(20,0)) / nullif(count(distinct user_id), 0) as decimal(38,6))
from dwt.dwt_trade_user_td
where dt = '${biz_dt}';
