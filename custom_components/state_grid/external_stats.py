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

import asyncio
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


async def _fetch_rows_via_app(hass, cons_no, start, end):
    """App 会话通道兜底：与 state_grid_backfill 同源（token 直连，不登录）。

    网页通道被裁剪/无会话时，用落盘的 App 设备画像 + 会话 token 直接拉
    [start, end] 的逐日电量，返回与网页行同形的 [{day, dayElePq}, ...]。
    """
    from . import app_api

    # 直接读落盘文件（不走 StateGridStore：app_device 文件的存储版本与
    # VERSION_STORAGE 不一致，经 Store 加载会返回 None）。与
    # state_grid_backfill.load_device_doc 同源。
    import json as _json
    import os as _os

    def _load_doc():
        path = _os.path.join(hass.config.config_dir, ".storage", "state_grid.app_device")
        try:
            with open(path, "r", encoding="utf-8") as f:
                raw = _json.load(f)
        except Exception as exc:
            LOGGER.warning("外部统计：读取 state_grid.app_device 失败：%s", str(exc)[:80])
            return {}
        return raw.get("data") if isinstance(raw.get("data"), dict) else raw

    doc = await hass.async_add_executor_job(_load_doc) or {}
    if not isinstance(doc, dict):
        doc = {}
    sess = doc.get("session") or {}
    if not sess.get("token"):
        LOGGER.warning("外部统计：App 兜底无会话 token（state_grid.app_device 缺失），跳过")
        return []
    # 绕开 AppChannel.__init__ 里的 AppDevice(hass) → Store(hass,...)：
    # 我们只需要那份已经落盘的画像 + 会话，不需要可写的 Store。
    dev = app_api.AppDevice.__new__(app_api.AppDevice)
    dev._store = None
    dev.doc = doc

    async def _noop_save():
        return None

    dev.async_save = _noop_save
    ch = app_api.AppChannel.__new__(app_api.AppChannel)
    ch.hass = hass
    ch.account = ""
    ch.password_md5 = ""
    ch.device = dev
    ch.token = str(sess.get("token") or "")
    ch.user_id = str(sess.get("user_id") or "")
    ch.province = str(sess.get("province") or "")
    ch.raw_accounts = [v for v in (sess.get("accounts") or []) if isinstance(v, dict)]
    ch.accounts = [app_api.AppAccount.from_api(v) for v in ch.raw_accounts]
    ch.expires_at = int(sess.get("expires_at") or 0)
    ch.last_error = ""
    ch.needs_device_sms = False
    ch._lock = asyncio.Lock()

    left = int(sess.get("expires_at") or 0) - datetime.now(CHINA).timestamp()
    LOGGER.warning(
        "外部统计：App 兜底启动（token 剩余 %.1f 天，%d 个户号）",
        left / 86400.0, len(ch.accounts))
    merged = {}
    for a in ch.accounts:
        a_no = str(getattr(a, "cons_no_src", "") or getattr(a, "cons_no_dst", "") or "")
        if cons_no and a_no and a_no != str(cons_no):
            continue
        resp = await ch.async_daily(a, start, end)
        rows = ((resp or {}).get("data") or {}).get("sevenEleList") or []
        for row in rows:
            day = str(row.get("day") or "")
            if day:
                merged[day] = row
        if not rows:
            LOGGER.warning(
                "外部统计：App 兜底 %s 无日点，code=%s data=%s",
                a_no or "?", (resp or {}).get("code"), str(resp)[:120])
    return list(merged.values())


def _query_range(now):
    """要拉的历史区间：去年整年 + 今年已过的日子（跨年曲线连续）。

    1 月 1 日时本年段为空，区间正好等于上一年整年——与旧 cron 回填
    (state_grid_backfill) 的年度口径一致，能源面板年视图依赖它。
    跨年边界 bug：若只用 now.year 做起始年，1 月 1 日会查出
    [2027-01-01, 2026-12-31]（start > end），接口静默回空。
    """
    end = (now - timedelta(days=1)).date()
    return date(now.year - 1, 1, 1), end


async def _fetch_year_rows(hass, client, account, now):
    """拉历史区间的逐日行：网页整区间 → 网页逐月 → App 会话兜底（含按年拆分）。"""
    fetch = _fetch_daily(client)
    start, end = _query_range(now)
    expected = (end - start).days + 2
    cons_no = account.get("consNo_dst") or account.get("consNo") or ""
    if fetch is not None:
        probe = dict(account)  # 浅拷贝：接口会把结果写进副本的 daily_bill_list，别污染真缓存
        try:
            await fetch(probe, end.year, start.isoformat(), end.isoformat())
        except Exception as exc:
            LOGGER.warning("外部统计：整区间拉取失败（%s），改用逐月回补", str(exc)[:80])
        else:
            rows = probe.get("daily_bill_list") or []
            if len(rows) >= expected * 0.5:
                return rows
            LOGGER.warning("外部统计：整区间只回了 %d/%d 行，改用逐月回补", len(rows), expected)
        rows = await _fetch_monthly_rows(client, account, start, end)
        if len(rows) >= expected * 0.5:
            return rows
        LOGGER.warning("外部统计：网页通道逐月回补也只拿到 %d/%d 行，改用 App 会话兜底",
                       len(rows), expected)
    else:
        LOGGER.warning("外部统计：数据客户端没有日账单接口（集成版本不匹配？），直接走 App 兜底")
    try:
        rows = await _fetch_rows_via_app(hass, cons_no, start, end)
        if len(rows) >= expected * 0.5:
            return rows
        # App 通道对超长区间可能静默回空：按自然年拆段重试
        merged = {}
        for y in range(start.year, end.year + 1):
            seg_s = max(start, date(y, 1, 1))
            seg_e = min(end, date(y, 12, 31))
            if seg_s > seg_e:
                continue
            for row in await _fetch_rows_via_app(hass, cons_no, seg_s, seg_e):
                merged[str(row.get("day") or "")] = row
        return list(merged.values())
    except Exception as exc:
        LOGGER.warning("外部统计：App 兜底拉取失败（%s）", str(exc)[:80])
        return []


async def _fetch_monthly_rows(client, account, start, end):
    """逐月回补（网页端 proven 的调用形状），按 day 去重合并。"""
    fetch = _fetch_daily(client)
    merged = {}
    m = date(start.year, start.month, 1)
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
            rows = await _fetch_year_rows(hass, client, account, now)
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
