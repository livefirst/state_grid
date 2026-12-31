# -*- coding: utf-8 -*-
"""外部统计：把逐日电量写成 00:00 对齐的日点统计（新实体，不动原有实体）。

背景
----
国网 App/网页接口在 T 日返回的是 T-1 日结束的累计，且更新时刻不规则；
Recorder 轮询"年度累计用电"传感器记下的不规则小时点，会把能源面板的
日柱差分挤到后一天（错位一天）。

本补丁用 HA 官方的 async_add_external_statistics，由集成自己维护一条
**全新的统计实体**（statistic_id = state_grid:<户号>），原有传感器及其
统计一概不动——已经在用本集成的面板、自动化、历史数据完全兼容。

    point(D 00:00 东八区) = acc(D)   （acc(D) = 截至 D 日 24:00 的累计）

能源面板日柱 change(D) = acc(D) - acc(D-1) = D 当天的真实用电量，
与国网 App 完全对齐。

数据来源：数据客户端的网页日账单通道（c24/f01，与 refresh_data 同源），
每天（10 点后首次刷新时）全量重写一次当年日点——保证历史数据不被
Recorder 的 purge_keep_days 清掉。
"""
from __future__ import annotations

from calendar import monthrange
from datetime import date, datetime, timedelta, timezone

from homeassistant.components.recorder.models import (
    StatisticData,
    StatisticMeanType,
    StatisticMetaData,
)
from homeassistant.components.recorder.statistics import async_add_external_statistics
from homeassistant.const import UnitOfEnergy
from homeassistant.util.unit_conversion import EnergyConverter

from .const import DOMAIN
from .utils.logger import LOGGER
from .utils.store import async_load_from_store, async_save_to_store

CHINA = timezone(timedelta(hours=8))
STORE_KEY = "state_grid.external_stats_v2"
# 每天最多尝试 3 轮（会话不可用等失败时按 5 分钟轮询间隔重试，别打爆网关）
MAX_ATTEMPTS_PER_DAY = 3
# 10 点前不跑：日账单数据上午才更新到位（与原 cron 脚本 12:10 的节奏一致）
RUN_AFTER_HOUR = 10


def _fetch_daily(client):
    """取客户端的日账单接口（原类内私有方法，名字混淆过的公开入口）。"""
    return getattr(client, "_StateGridDataClient__get_door_daily_bill", None)


async def _fetch_year_rows(client, account, now):
    """拉当年 1/1 到昨天的逐日行：先试一个整年区间，失败/被裁剪就逐月回补。"""
    fetch = _fetch_daily(client)
    if fetch is None:
        LOGGER.warning("外部统计：数据客户端没有日账单接口（集成版本不匹配？），本轮跳过")
        return []
    year = now.year
    end = (now - timedelta(days=1)).date()
    start_str = "%d-01-01" % year
    end_str = end.strftime("%Y-%m-%d")
    probe = dict(account)  # 浅拷贝：接口会把结果写进副本的 daily_bill_list，别污染真缓存
    try:
        await fetch(probe, year, start_str, end_str)
    except Exception as exc:
        LOGGER.warning("外部统计：整年区间拉取失败（%s），改用逐月回补", str(exc)[:80])
    else:
        rows = probe.get("daily_bill_list") or []
        expected = (end - date(year, 1, 1)).days + 2
        if len(rows) >= expected * 0.8:
            return rows
        LOGGER.warning("外部统计：整年区间只回了 %d/%d 行，改用逐月回补", len(rows), expected)
    return await _fetch_monthly_rows(client, account, year, end)


async def _fetch_monthly_rows(client, account, year, end):
    """逐月回补（网页端 proven 的调用形状），按 day 去重合并。"""
    fetch = _fetch_daily(client)
    merged = {}
    m = date(year, 1, 1)
    while m <= end:
        m_end = date(m.year, m.month, monthrange(m.year, m.month)[1])
        seg_end = min(m_end, end)
        probe = dict(account)
        try:
            await fetch(probe, m.year, m.strftime("%Y-%m-01"), seg_end.strftime("%Y-%m-%d"))
        except Exception as exc:
            LOGGER.warning("外部统计：月区间 %s 拉取失败：%s", m.strftime("%Y-%m"), str(exc)[:80])
        else:
            for row in probe.get("daily_bill_list") or []:
                day = str(row.get("day") or "")
                if day:
                    merged[day] = row
        m = (date(m.year, m.month, 28) + timedelta(days=4)).replace(day=1)
    return list(merged.values())


def _build_stats(rows, cons_no):
    """行 -> StatisticData 列表：point(D 00:00) = acc(D)，全序列单调。"""
    parsed = []
    for row in rows or []:
        day = str(row.get("day") or "")
        try:
            ele = float(row.get("dayElePq"))
        except (TypeError, ValueError):
            continue
        if ele < 0:
            LOGGER.warning("外部统计 %s：%s 电量为负 %.2f，跳过", cons_no, day, ele)
            continue
        try:
            if len(day) == 8 and day.isdigit():
                d = datetime.strptime(day, "%Y%m%d")
            else:
                d = datetime.strptime(day[:10], "%Y-%m-%d")
        except ValueError:
            continue
        parsed.append((d, ele))
    parsed.sort(key=lambda x: x[0])
    stats = []
    acc = 0.0
    prev = None
    for d, ele in parsed:
        if prev is not None and (d - prev).days != 1:
            LOGGER.warning(
                "外部统计 %s：%s 与上一点相差 %d 天，序列可能有洞（照写，不中断）",
                cons_no, d.strftime("%Y-%m-%d"), (d - prev).days)
        acc += ele
        stats.append(StatisticData(
            start=d.replace(tzinfo=CHINA),
            state=round(acc, 3),
            sum=round(acc, 3),
        ))
        prev = d
    return stats


def _build_cost_stats(account):
    """月账单 -> 电费 StatisticData：point(M 1日 00:00) = 截至月末的累计电费。

    数据来自 refresh_data 已缓存的 year_bill_list（monthEleCost），零额外请求。
    日账单接口不提供每日电费（thisAmt 恒空），月粒度是接口能给的最细口径。
    """
    parsed = []
    for row in account.get("year_bill_list") or []:
        m = str(row.get("month") or "")
        try:
            cost = float(row.get("monthEleCost"))
        except (TypeError, ValueError):
            continue
        if cost < 0:
            continue
        try:
            d = datetime.strptime(m[:6], "%Y%m")
        except ValueError:
            continue
        parsed.append((d, cost))
    parsed.sort(key=lambda x: x[0])
    stats = []
    acc = 0.0
    for d, cost in parsed:
        acc += cost
        stats.append(StatisticData(
            start=d.replace(tzinfo=CHINA),
            state=round(acc, 3),
            sum=round(acc, 3),
        ))
    return stats


async def async_refresh_daily_statistics(hass, client) -> None:
    """coordinator 每轮刷新后调用：每天 10 点后首轮做一次全量重写（幂等）。"""
    now = datetime.now(CHINA)
    if now.hour < RUN_AFTER_HOUR:
        return
    today = now.strftime("%Y-%m-%d")
    state = await async_load_from_store(hass, STORE_KEY) or {}
    if state.get("last_full_run") == today:
        return
    if state.get("attempt_date") == today and state.get("attempts", 0) >= MAX_ATTEMPTS_PER_DAY:
        return
    accounts = client.get_door_account_list()
    if not accounts:
        return
    wrote = 0
    for account in accounts:
        cons_no = account.get("consNo_dst") or account.get("consNo") or ""
        if not cons_no:
            continue
        try:
            rows = await _fetch_year_rows(client, account, now)
            stats = _build_stats(rows, cons_no)
            if not stats:
                LOGGER.warning("外部统计 %s：没有可用日点，本轮不写", cons_no)
                continue
            metadata = StatisticMetaData(
                has_mean=False,
                mean_type=StatisticMeanType.NONE,
                has_sum=True,
                name="国网日用电 " + cons_no,
                source=DOMAIN,
                statistic_id=DOMAIN + ":" + cons_no,
                unit_class=EnergyConverter.UNIT_CLASS,
                unit_of_measurement=UnitOfEnergy.KILO_WATT_HOUR,
            )
            async_add_external_statistics(hass, metadata, stats)
            wrote += 1
            LOGGER.warning(
                "外部统计 %s：写入 %d 个日点（%s ~ %s），末点累计 %.2f kWh",
                metadata["statistic_id"], len(stats),
                stats[0]["start"].strftime("%Y-%m-%d"),
                stats[-1]["start"].strftime("%Y-%m-%d"),
                stats[-1]["sum"])
            # 电费统计（月粒度，来自月账单 monthEleCost），与用电统计同批写入
            cost_stats = _build_cost_stats(account)
            if cost_stats:
                cost_metadata = StatisticMetaData(
                    has_mean=False,
                    mean_type=StatisticMeanType.NONE,
                    has_sum=True,
                    name="国网电费 " + cons_no,
                    source=DOMAIN,
                    statistic_id=DOMAIN + ":" + cons_no + "_cost",
                    unit_class=None,
                    unit_of_measurement="CNY",
                )
                async_add_external_statistics(hass, cost_metadata, cost_stats)
                LOGGER.warning(
                    "外部统计 %s：写入 %d 个月费用点（%s ~ %s），末点累计 %.2f 元",
                    cost_metadata["statistic_id"], len(cost_stats),
                    cost_stats[0]["start"].strftime("%Y-%m"),
                    cost_stats[-1]["start"].strftime("%Y-%m"),
                    cost_stats[-1]["sum"])
        except Exception as exc:
            # 任何一户失败都不影响计数与存档，按当日尝试次数限流，别轰炸网关
            LOGGER.warning("外部统计 %s 写入失败：%s %s",
                           cons_no, type(exc).__name__, str(exc)[:120])
    if wrote:
        state["last_full_run"] = today
        state["attempt_date"] = today
        state["attempts"] = 0
    else:
        state["attempt_date"] = today
        state["attempts"] = state.get("attempts", 0) + 1
        LOGGER.warning("外部统计：本轮没有任何户号写入（当日第 %d 次尝试）", state["attempts"])
    await async_save_to_store(hass, STORE_KEY, state)
