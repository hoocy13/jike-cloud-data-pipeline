"""Replace the latest Douyin goods inventory after validating a full export."""

import argparse
from contextlib import closing
from datetime import datetime, timedelta, timezone
from io import BytesIO
import json
import os
from pathlib import Path
import sys
import time
from urllib.parse import parse_qs, urlsplit

import pymysql
import requests
from openpyxl import load_workbook

from sync_curl_auth import parse_curl_text

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from config import DB_CONFIG

HOST = "https://bscm.jinritemai.com"
EXPORT_PATH = "/api/inventory/supplier/gei/generalExport"
PROGRESS_PATH = "/api/inventory/supplier/gei/queryTaskProgress"
DOWNLOAD_PATH = "/api/inventory/supplier/gei/downloadFile"
TABLE = "抖音货品库存"
SHADOW = TABLE + "_shadow"
OLD = TABLE + "_old"
FIELDS = ("货品编码", "仓库编码", "货品名称", "货品条码", "品牌名称", "仓库名称", "经营模式",
          "总库存", "在途库存", "良品在库", "良品可用", "普通残次库存")


def load_export_request(path):
    auth = parse_curl_text(path.read_text(encoding="utf-8-sig"))
    url = urlsplit(auth["url"])
    query = parse_qs(url.query)
    filters = json.loads(query.get("queryParams", ["{}"])[0])
    if not (
        url.scheme == "https" and url.netloc == "bscm.jinritemai.com" and url.path == EXPORT_PATH
        and query.get("bizType") == ["ScmInventory"] and query.get("bizSubType") == ["SelfCargoInventory"]
        and isinstance(filters, dict) and not filters.keys() - {"page", "pageSize"} and auth["cookie"]
    ):
        raise ValueError("需要清空筛选条件后的全量库存导出登录态")
    return auth, query


def request(session, url, params=None, *, stage):
    try:
        response = session.get(url, params=params, timeout=(10, 35), allow_redirects=False)
    except requests.RequestException:
        raise RuntimeError(f"BSCM {stage}网络请求失败") from None
    if response.status_code != 200:
        raise RuntimeError(f"BSCM {stage} HTTP {response.status_code}")
    return response


def payload(response):
    try:
        body = response.json()
    except ValueError:
        raise RuntimeError("BSCM 未返回任务数据，请检查登录态") from None
    if not isinstance(body, dict) or body.get("code") not in (None, 0, "0", 200, "200"):
        raise RuntimeError("BSCM 拒绝了库存请求，请检查登录态和接口参数")
    data = body.get("data", body)
    if not isinstance(data, dict):
        raise RuntimeError("BSCM 任务数据格式异常")
    return data


def fetch(auth, query, progress_path, download_path):
    for path in (progress_path, download_path):
        if not path.startswith("/api/") or any(char in path for char in ("?", "#", "\\")):
            raise ValueError("进度和下载接口必须是 BSCM API 路径")
    with requests.Session() as session:
        session.headers.update({name: value for name, value in auth["headers"].items()
                                if name.lower() in {"accept", "accept-language", "menukey", "referer", "user-agent"}})
        session.headers["Cookie"] = auth["cookie"]
        task_id = payload(request(session, auth["url"], stage="发起导出")).get("taskId")
        if not task_id:
            raise RuntimeError("库存导出未返回任务编号")
        params = {"taskId": task_id, "subject_aid": query.get("subject_aid", ["305219"])[0]}
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            status = payload(request(session, HOST + progress_path, params, stage="查询导出进度"))
            if str(status.get("taskStatus")) == "30":
                expected = int(status.get("totalRecordCount") or 0)
                if expected <= 0:
                    raise RuntimeError("导出任务未返回有效总行数")
                content = request(session, HOST + download_path, params, stage="下载导出文件").content
                if not content.startswith(b"PK\x03\x04"):
                    raise RuntimeError("BSCM 下载未返回 Excel 工作簿")
                return content, expected
            if str(status.get("taskStatus")) == "-10":
                raise RuntimeError("直营仓库存导出任务失败")
            time.sleep(2)
    raise RuntimeError("直营仓库存导出等待超时")


def parse_rows(content, expected):
    with closing(load_workbook(BytesIO(content), read_only=True, data_only=True)) as workbook:
        sheet = workbook.active
        sheet.reset_dimensions()
        rows = iter(sheet.values)
        headers = next(rows, ())
        if not set((*FIELDS, "仓分组")).issubset(headers):
            raise ValueError("库存导出缺少必要列")
        result = {}
        file_count = 0
        for cells in rows:
            if all(value is None for value in cells):
                continue
            file_count += 1
            item = dict(zip(headers, cells))
            warehouse_group = str(item.get("仓分组") or "").strip()
            if not warehouse_group:
                raise ValueError("文件含缺少仓分组的库存")
            key = tuple(item.get(field) for field in FIELDS[:2])
            if not all(isinstance(value, str) and value.strip() for value in key):
                raise ValueError("货品或仓库编码缺失，或未按文本导出")
            key = tuple(value.strip() for value in key)
            if key in result:
                raise ValueError("货品编码和仓库编码重复")
            result[key] = (*key, *(item.get(field) for field in FIELDS[2:7]),
                           *(int(str(item[field]).strip()) for field in FIELDS[7:]),
                           warehouse_group, json.dumps(item, default=str, ensure_ascii=False))
    if expected <= 0 or file_count != expected:
        raise ValueError(f"文件 {file_count} 行，与预期 {expected} 行不一致")
    if not result:
        raise ValueError("文件没有库存记录")
    return list(result.values())


def publish(rows, captured_at, database_config):
    if not rows:
        raise ValueError("禁止发布空库存")
    for attempt in range(1, 6):
        try:
            connection = pymysql.connect(**{**database_config, "autocommit": True})
            break
        except pymysql.OperationalError as exc:
            if attempt == 5 or exc.args[0] not in (2002, 2003, 2006, 2013):
                raise
            print(f"[WARN] MySQL connect failed ({attempt}/5), retrying in 10s", flush=True)
            time.sleep(10)
    with closing(connection) as db, db.cursor() as cursor:
        cursor.execute("SELECT GET_LOCK('ods:douyin_direct_inventory', 10)")
        if cursor.fetchone()[0] != 1:
            raise RuntimeError("另一个库存发布任务正在运行")
        cursor.execute(f"""CREATE TABLE IF NOT EXISTS `{TABLE}` (
            `货品编码` VARCHAR(64) NOT NULL, `仓库编码` VARCHAR(64) NOT NULL,
            `货品名称` TEXT, `货品条码` TEXT, `品牌名称` TEXT, `仓库名称` TEXT, `经营模式` TEXT,
            `总库存` BIGINT NOT NULL, `在途库存` BIGINT NOT NULL, `良品在库` BIGINT NOT NULL,
            `良品可用` BIGINT NOT NULL, `普通残次库存` BIGINT NOT NULL,
            `仓分组` VARCHAR(32) NOT NULL, `原始字段` JSON NOT NULL, `采集时间` DATETIME NOT NULL,
            INDEX (`仓分组`),
            PRIMARY KEY (`货品编码`, `仓库编码`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""")
        cursor.execute(f"SELECT MAX(`采集时间`) FROM `{TABLE}`")
        live_time = cursor.fetchone()[0]
        if live_time is not None and live_time > captured_at:
            raise RuntimeError("正式表已有更新的库存，拒绝旧批次覆盖")
        cursor.execute(f"DROP TABLE IF EXISTS `{SHADOW}`, `{OLD}`")
        cursor.execute(f"CREATE TABLE `{SHADOW}` LIKE `{TABLE}`")
        columns = ", ".join(f"`{field}`" for field in (*FIELDS, "仓分组", "原始字段", "采集时间"))
        placeholders = ", ".join(["%s"] * (len(FIELDS) + 3))
        cursor.executemany(f"INSERT INTO `{SHADOW}` ({columns}) VALUES ({placeholders})",
                           [(*row, captured_at) for row in rows])
        cursor.execute(f"SELECT COUNT(*), SUM(`总库存`), SUM(`在途库存`) FROM `{SHADOW}`")
        count, total, transit = cursor.fetchone()
        if (count, total, transit) != (len(rows), sum(row[7] for row in rows), sum(row[8] for row in rows)):
            raise ValueError("影子表条数或库存汇总不一致")
        cursor.execute(f"RENAME TABLE `{TABLE}` TO `{OLD}`, `{SHADOW}` TO `{TABLE}`")
        cursor.execute(f"DROP TABLE `{OLD}`")
        print(f"[DONE] 抖音全量货品库存 {count} 行，总库存 {total}，在途 {transit}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curl", type=Path, default=ROOT / "curl" / "抖音全量库存导出_curl.txt")
    parser.add_argument("--progress-path", default=os.getenv("BSCM_INVENTORY_PROGRESS_PATH") or PROGRESS_PATH)
    parser.add_argument("--download-path", default=os.getenv("BSCM_INVENTORY_DOWNLOAD_PATH") or DOWNLOAD_PATH)
    parser.add_argument("--file", type=Path, help="验证已下载的货品库存导出文件")
    parser.add_argument("--expected-rows", type=int)
    parser.add_argument("--publish-file", action="store_true", help="校验文件后发布至 ODS")
    parser.add_argument("--validate-export", action="store_true", help="联调自动导出、下载和文件校验，不写 ODS")
    parser.add_argument("--captured-at", help="导出任务创建时间，ISO 8601 格式，必须带时区")
    args = parser.parse_args()
    try:
        if args.validate_export and args.file:
            raise ValueError("--validate-export 仅用于自动导出")
        if args.publish_file and (not args.file or not args.captured_at):
            raise ValueError("--publish-file 必须与 --file 和 --captured-at 一起使用")
        if args.captured_at and not args.publish_file:
            raise ValueError("--captured-at 仅用于 --publish-file")
        china_timezone = timezone(timedelta(hours=8))
        if args.file:
            rows = parse_rows(args.file.read_bytes(), args.expected_rows or 0)
            print(f"[OK] 抖音货品库存文件 {len(rows)} 行，直营仓 {sum(row[-2] == '直营仓' for row in rows)} 行")
            if args.publish_file:
                if not {"商家仓", "直营仓"}.issubset(row[-2] for row in rows):
                    raise ValueError("手工发布需要同时包含商家仓和直营仓的全量文件")
                captured = datetime.fromisoformat(args.captured_at)
                if captured.utcoffset() is None or captured > datetime.now(china_timezone):
                    raise ValueError("采集时间必须包含时区，且不能晚于当前时间")
                captured_at = captured.astimezone(china_timezone).replace(tzinfo=None, microsecond=0)
                publish(rows, captured_at, {**DB_CONFIG, "database": "ods"})
            return
        auth, query = load_export_request(args.curl)
        captured_at = datetime.now(china_timezone).replace(tzinfo=None, microsecond=0)
        content, expected = fetch(auth, query, args.progress_path, args.download_path)
        rows = parse_rows(content, expected)
        if args.validate_export:
            print(f"[OK] 自动导出校验通过：全量 {len(rows)} 行，直营仓 {sum(row[-2] == '直营仓' for row in rows)} 行")
            return
        publish(rows, captured_at, {**DB_CONFIG, "database": "ods"})
    except (OSError, RuntimeError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
