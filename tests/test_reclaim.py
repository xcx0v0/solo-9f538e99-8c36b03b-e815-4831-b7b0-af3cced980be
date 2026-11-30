"""按会话回收卷空间（打洞）专项测试。

覆盖：
* 未确认页仍可按原页号重取/确认，回收不影响两路取页；
* 回收与取页交错时，续扫行号与正文和“不回收”的基准会话完全一致；
* 回收前后磁盘实占字节、本次释放量；重复调用本次释放为 0；
* 回收失败（注入不支持打洞）报 409，会话仍可取页，修复后重试成功；
* 回收不触发重新解压（源包仍只解压一遍）。
"""
import errno
import gzip
import io
import json
import os

import pytest
from fastapi.testclient import TestClient

import app.session as sess_mod
from app.main import app

client = TestClient(app)


# ---------------------------------------------------------------------------
# 工具
# ---------------------------------------------------------------------------
def make_gz(lines: list) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        for obj in lines:
            gz.write(
                (json.dumps(obj, sort_keys=True) + "\n").encode()
            )
    return buf.getvalue()


def upload(gz_bytes: bytes, **cfg) -> str:
    data = {
        "level": str(cfg.get("level", "ERROR")),
        "min_duration_ms": str(cfg.get("min_duration_ms", 1000)),
        "page_size": str(cfg.get("page_size", 10)),
        "max_pending_bytes": str(cfg.get("max_pending_bytes", 1_000_000)),
    }
    r = client.post(
        "/sessions",
        files={"file": ("deploy.jsonl.gz", gz_bytes, "application/gzip")},
        data=data,
    )
    assert r.status_code == 201, r.text
    return r.json()["session_id"]


def big_log(n: int = 1500) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        rows.append(
            {
                "level": "ERROR" if i % 4 == 0 else "INFO",
                "duration_ms": 1500 if i % 5 == 0 else 5,
                "msg": f"line-{i}-" + "z" * 80,
            }
        )
    return rows


LOG = big_log()
GZ = make_gz(LOG)


@pytest.fixture()
def punch_supported():
    """探测 DATA_DIR 所在卷是否真正支持打洞（容器卷一般是 ext4/overlay）。"""
    from app.main import manager

    probe = manager.uploads / "punch-probe.bin"
    probe.write_bytes(b"x" * 8192)
    fd = os.open(probe, os.O_RDWR)
    ok = True
    try:
        sess_mod.punch_hole(fd, 4096)
        ok = os.stat(probe).st_blocks * 512 < 8192
    except OSError:
        ok = False
    finally:
        os.close(fd)
        probe.unlink(missing_ok=True)
    return ok


@pytest.fixture()
def sid():
    # 预算放足够大，避免本文件的用例被暂存背压截断（背压由 test_flow.py 覆盖）
    s = upload(GZ, page_size=20, max_pending_bytes=2_000_000)
    yield s
    client.delete(f"/sessions/{s}")


def drain_and_reclaim(s: str, *, reclaim_every: int | None) -> list[dict]:
    """交错取页/确认/回收，把两路读到 EOF，收集全部命中行；返回每路结果。

    短页可能 page_no=None 但 eof=False（扫描暂停/另一路停读），
    只有 eof=True 且该路确无未交付行时才算读完。
    """
    collected = {"errors": [], "slow": []}
    pages_seen: dict[str, list[int]] = {"errors": [], "slow": []}
    steps = 0
    done = set()
    guard = 0
    while done != set(sess_mod.STREAMS):
        guard += 1
        assert guard < 5000, "drain 未在有限步内收敛"
        for stream in sess_mod.STREAMS:
            if stream in done:
                continue
            r = client.post(f"/sessions/{s}/streams/{stream}/pages/next")
            if r.status_code == 409:  # 该路已取消才会出现，这里不取消
                done.add(stream)
                continue
            assert r.status_code == 200, r.text
            payload = r.json()
            if payload["page_no"] is not None:
                pages_seen[stream].append(payload["page_no"])
                collected[stream].extend(payload["rows"])
            if reclaim_every is not None:
                steps += 1
                if steps % reclaim_every == 1:
                    rr = client.post(f"/sessions/{s}/reclaim")
                    assert rr.status_code == 200, rr.text
            # 确认除最新一页外的全部已发页，及时释放暂存、推动续扫
            while len(pages_seen[stream]) > 1:
                old = pages_seen[stream].pop(0)
                ar = client.post(f"/sessions/{s}/streams/{stream}/pages/{old}/ack")
                assert ar.status_code == 200, ar.text
            st = client.get(f"/sessions/{s}").json()["streams"][stream]
            # 终止条件：扫描确到 EOF 且本路命中行全部交付。
            # 仅 matched==delivered 不作数（可能只是已扫部分交付完，后面还有未扫行）；
            # 空短页（page_no=None 且 eof=False）会让循环继续推进扫描，不会死循环。
            if payload["eof"] and st["matched"] == st["delivered"]:
                done.add(stream)
    return collected


# ---------------------------------------------------------------------------
# 1. 回收后未确认页仍可重取/确认；磁盘实占下降、逻辑大小不变、续扫内容一致
# ---------------------------------------------------------------------------
def test_reclaim_keeps_unconfirmed_pages_and_frees_blocks(sid, punch_supported):
    s = sid
    p1 = client.post(f"/sessions/{s}/streams/errors/pages/next").json()
    p2 = client.post(f"/sessions/{s}/streams/slow/pages/next").json()
    assert p1["page_no"] and p2["page_no"]

    st_before = client.get(f"/sessions/{s}").json()
    logical = st_before["disk"]["logical_file_size"]
    disk_before = st_before["disk"]["disk_bytes"]

    r = client.post(f"/sessions/{s}/reclaim")
    assert r.status_code == 200, r.text
    rec = r.json()
    assert rec["disk_bytes_before"] == disk_before
    assert rec["disk_bytes_after"] <= disk_before
    assert rec["logical_file_size"] == logical  # 打洞带 KEEP_SIZE
    assert rec["reclaimed_bytes"] == disk_before - rec["disk_bytes_after"]
    if punch_supported:
        assert rec["reclaimed_bytes"] > 0
        assert rec["punched_prefix_bytes"] > 0
        # 状态接口与回收接口口径一致
        st_after = client.get(f"/sessions/{s}").json()
        assert st_after["disk"]["disk_bytes"] == rec["disk_bytes_after"]
        assert st_after["disk"]["total_reclaimed_bytes"] == rec["reclaimed_bytes"]
    else:
        pytest.skip("卷不支持打洞，仅校验接口语义")

    # 两路未确认页仍按原页号重取，正文与回收前一致
    again1 = client.get(f"/sessions/{s}/streams/errors/pages/{p1['page_no']}")
    assert again1.status_code == 200
    assert [row["line_no"] for row in again1.json()["rows"]] == [
        row["line_no"] for row in p1["rows"]
    ]
    again2 = client.get(f"/sessions/{s}/streams/slow/pages/{p2['page_no']}")
    assert [row["body"] for row in again2.json()["rows"]] == [
        row["body"] for row in p2["rows"]
    ]

    # 确认仍然可用
    ack = client.post(f"/sessions/{s}/streams/errors/pages/{p1['page_no']}/ack")
    assert ack.status_code == 200

    # 续扫一路到 EOF：行号连续递增、正文与源日志一致
    seen = [row["line_no"] for row in p1["rows"]]
    for _ in range(100):
        r = client.post(f"/sessions/{s}/streams/errors/pages/next").json()
        assert r["paused"] is False  # 预算足够，不应触发背压暂停
        if r["page_no"] is not None:
            seen.extend(row["line_no"] for row in r["rows"])
            for row in r["rows"]:
                assert row["body"]["level"] == "ERROR"
            client.post(
                f"/sessions/{s}/streams/errors/pages/{r['page_no']}/ack"
            )
        if r["eof"]:
            break
    else:
        pytest.fail("errors 路未在有限页内到达 EOF")
    expected = [i for i in range(1, len(LOG) + 1) if i % 4 == 0]
    assert seen == expected


# ---------------------------------------------------------------------------
# 2. 重复回收：没有新增整前缀时本次释放量为 0，累计值不变
# ---------------------------------------------------------------------------
def test_reclaim_is_idempotent(sid, punch_supported):
    if not punch_supported:
        pytest.skip("卷不支持打洞")
    s = sid
    client.post(f"/sessions/{s}/streams/errors/pages/next")
    first = client.post(f"/sessions/{s}/reclaim").json()
    assert first["reclaimed_bytes"] > 0

    second = client.post(f"/sessions/{s}/reclaim").json()
    assert second["disk_bytes_before"] == first["disk_bytes_after"]
    assert second["disk_bytes_after"] == first["disk_bytes_after"]
    assert second["reclaimed_bytes"] == 0
    assert second["total_reclaimed_bytes"] == first["total_reclaimed_bytes"]
    assert second["reclaimable_bytes"] == 0

    # 继续取页产生新的已读前缀后，再回收只计本次新增释放量
    for _ in range(5):
        client.post(f"/sessions/{s}/streams/errors/pages/next")
    third = client.post(f"/sessions/{s}/reclaim").json()
    assert third["disk_bytes_before"] == second["disk_bytes_after"]
    assert third["reclaimed_bytes"] >= 0
    assert third["total_reclaimed_bytes"] == (
        first["total_reclaimed_bytes"] + third["reclaimed_bytes"]
    )


# ---------------------------------------------------------------------------
# 3. 回收失败：报 409，磁盘与记账不变，会话仍可取页，重试成功
# ---------------------------------------------------------------------------
def test_reclaim_failure_is_recoverable(sid, monkeypatch, punch_supported):
    s = sid
    client.post(f"/sessions/{s}/streams/errors/pages/next")
    st = client.get(f"/sessions/{s}").json()
    disk_before = st["disk"]["disk_bytes"]
    punched_before = st["disk"]["punched_prefix_bytes"]

    def boom(fd, length):
        raise OSError(errno.EOPNOTSUPP, "operation not supported")

    monkeypatch.setattr(sess_mod, "punch_hole", boom)
    r = client.post(f"/sessions/{s}/reclaim")
    assert r.status_code == 409
    assert "reclaim failed" in r.json()["detail"]

    # 失败未改动任何记账
    st2 = client.get(f"/sessions/{s}").json()
    assert st2["disk"]["disk_bytes"] == disk_before
    assert st2["disk"]["punched_prefix_bytes"] == punched_before
    assert st2["disk"]["total_reclaimed_bytes"] == 0

    # 会话仍可正常取页/重取
    p = client.post(f"/sessions/{s}/streams/slow/pages/next")
    assert p.status_code == 200 and p.json()["page_no"] is not None
    rf = client.get(f"/sessions/{s}/streams/slow/pages/{p.json()['page_no']}")
    assert rf.status_code == 200

    monkeypatch.undo()  # 恢复真实打洞
    if not punch_supported:
        return
    ok = client.post(f"/sessions/{s}/reclaim")
    assert ok.status_code == 200
    body = ok.json()
    assert body["disk_bytes_after"] <= disk_before
    assert body["total_reclaimed_bytes"] == body["reclaimed_bytes"]


# ---------------------------------------------------------------------------
# 4. 交错回收 vs 不回收基准：两路行号与正文逐行一致
# ---------------------------------------------------------------------------
def test_interleaved_reclaim_matches_baseline(punch_supported):
    if not punch_supported:
        pytest.skip("卷不支持打洞")
    s_reclaim = upload(GZ, page_size=20, max_pending_bytes=2_000_000)
    s_base = upload(GZ, page_size=20, max_pending_bytes=2_000_000)
    try:
        got = drain_and_reclaim(s_reclaim, reclaim_every=3)
        want = drain_and_reclaim(s_base, reclaim_every=None)
        for stream in sess_mod.STREAMS:
            assert [r["line_no"] for r in got[stream]] == [
                r["line_no"] for r in want[stream]
            ]
            assert [r["body"] for r in got[stream]] == [
                r["body"] for r in want[stream]
            ]
        # 基准会话应命中所有 ERROR 行 / 所有 duration_ms>=1000 行
        assert [r["line_no"] for r in want["errors"]] == [
            i for i in range(1, len(LOG) + 1) if i % 4 == 0
        ]
        assert [r["line_no"] for r in want["slow"]] == [
            i for i in range(1, len(LOG) + 1) if i % 5 == 0
        ]
    finally:
        client.delete(f"/sessions/{s_reclaim}")
        client.delete(f"/sessions/{s_base}")


# ---------------------------------------------------------------------------
# 5. 回收不重新解压：gzip.open 调用次数不因回收增加
# ---------------------------------------------------------------------------
def test_reclaim_does_not_reopen_gzip(sid, monkeypatch):
    s = sid
    real_open = gzip.open
    calls = []

    def counting_open(*args, **kwargs):
        calls.append(1)
        return real_open(*args, **kwargs)

    monkeypatch.setattr(sess_mod.gzip, "open", counting_open)
    calls.clear()

    client.post(f"/sessions/{s}/streams/errors/pages/next")
    client.post(f"/sessions/{s}/reclaim")
    client.post(f"/sessions/{s}/streams/slow/pages/next")
    client.post(f"/sessions/{s}/reclaim")
    assert calls == []  # 取页与回收都没有重新打开 gzip 源文件


# ---------------------------------------------------------------------------
# 6. 未知会话回收 404；OpenAPI 已登记入口
# ---------------------------------------------------------------------------
def test_reclaim_unknown_session_and_schema():
    assert client.post("/sessions/nope/reclaim").status_code == 404
    spec = client.get("/openapi.json").json()
    assert "/sessions/{sid}/reclaim" in spec["paths"]
