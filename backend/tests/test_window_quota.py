"""窗口放行凭证与消费额度约束的契约测试。

场景主线：A 窗 10 点关窗、B 窗随即开始；W-4 在 A 窗占额后回执响应丢失，
项目方按同一业务编号到 B 窗补办；A 的迟到回执只结算一次，B 用自己的额度继续办理，
且 B 的额度还能领取另一独立任务。
"""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from app.dispatch_feature import (
    Delivery,
    Lease,
    Receipt,
    WindowDefinition,
    WindowPassRequest,
    acknowledge,
    claim,
    enqueue,
    issue_pass,
    jobs,
    list_passes,
    list_windows,
    register_window,
)
from fastapi import HTTPException


class WindowQuotaTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )
        self.clock = 946_684_800.0  # 固定基准时刻
        patcher = patch("app.dispatch_feature.time.time", lambda: self.clock)
        patcher.start()
        self.addCleanup(patcher.stop)

    def tick(self, seconds=1.0):
        self.clock += seconds

    def make_windows(self):
        # A 窗 [10:00, 10:10) 与 B 窗 [10:10, 10:20)，首尾相接，各只有 1 个额度。
        t0 = self.clock
        register_window(
            WindowDefinition.model_validate(
                {
                    "窗口编号": "A",
                    "目标队列": "Q1",
                    "窗口起点": t0,
                    "窗口终点": t0 + 10,
                    "消费额度": 1,
                }
            )
        )
        register_window(
            WindowDefinition.model_validate(
                {
                    "窗口编号": "B",
                    "目标队列": "Q1",
                    "窗口起点": t0 + 10,
                    "窗口终点": t0 + 20,
                    "消费额度": 1,
                }
            )
        )

    def test_w4_handover_idempotent_ack_and_independent_quota(self):
        self.make_windows()
        # 1. W-4 投到 Q1 队列，并在 A 窗申请放行凭证、领取租约（占用 A 的额度）。
        enqueue(Delivery(reference="W-4", message="排期任务", queue="Q1"))
        pass_a = issue_pass(WindowPassRequest.model_validate(
            {"窗口编号": "A", "目标队列": "Q1"}
        ))
        lease_a = claim(Lease(worker="node-a", permit=pass_a["窗口凭证"]))
        self.assertEqual(lease_a["窗口编号"], "A")
        windows = {w["窗口编号"]: w for w in list_windows()}
        self.assertEqual(windows["A"]["占额中"], 1)
        self.assertEqual(windows["B"]["占额中"], 0)

        # 2. A 额度已被 W-4 占满，A 窗内第二张凭证/第二次领取均被拒绝。
        with self.assertRaises(HTTPException) as error:
            issue_pass(WindowPassRequest.model_validate(
                {"窗口编号": "A", "目标队列": "Q1"}
            ))
        self.assertEqual(error.exception.status_code, 409)

        # 3. 时间推进到 B 窗：A 已关窗，A 凭证不能再领；同号补办请求用 B 凭证。
        self.tick(10)
        with self.assertRaises(HTTPException) as error:
            issue_pass(WindowPassRequest.model_validate(
                {"窗口编号": "A", "目标队列": "Q1"}
            ))
        self.assertEqual(error.exception.status_code, 409)

        # 同号补办登记：幂等返回原记录，业务编号仍解释为同一条投递。
        again = enqueue(Delivery(reference="W-4", message="排期任务", queue="Q1"))
        self.assertEqual(again["id"], lease_a["id"])

        pass_b = issue_pass(WindowPassRequest.model_validate(
            {"窗口编号": "B", "目标队列": "Q1"}
        ))
        # A 的额度仍被迟到的租约占着，B 的额度独立可用。
        windows = {w["窗口编号"]: w for w in list_windows()}
        self.assertEqual(windows["A"]["占额中"], 1)
        self.assertEqual(windows["B"]["占额中"], 0)

        # 4. A 的迟到回执（正确 token）完成第一次结算，只归还 A 的额度一次。
        ack1 = acknowledge(lease_a["id"], Receipt(
            token=lease_a["token"], window_code="A"
        ))
        self.assertEqual(ack1["结算"], "额度已归还窗口")
        windows = {w["窗口编号"]: w for w in list_windows()}
        self.assertEqual(windows["A"]["占额中"], 0)
        self.assertEqual(windows["A"]["已结算"], 1)
        self.assertEqual(windows["B"]["占额中"], 0)

        # 5. A 回执重复：幂等，不产生第二次结算。
        ack2 = acknowledge(lease_a["id"], Receipt(
            token=lease_a["token"], window_code="A"
        ))
        self.assertIn("重复回执", ack2["结算"])
        windows = {w["窗口编号"]: w for w in list_windows()}
        self.assertEqual(windows["A"]["已结算"], 1)
        self.assertEqual(windows["A"]["占额中"], 0)

        # 6. B 凭证不能再领到已完成的 W-4（同号选择可解释：W-4 已由 A 结算），
        #    但凭证保持有效，可领取另一独立任务，且用的是 B 自己的额度。
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-b", permit=pass_b["窗口凭证"]))
        self.assertEqual(error.exception.status_code, 409)
        permit_rows = {p["窗口凭证"]: p for p in list_passes()}
        self.assertEqual(permit_rows[pass_b["窗口凭证"]]["状态"], "有效")

        enqueue(Delivery(reference="W-5", message="独立任务", queue="Q1"))
        lease_b = claim(Lease(worker="node-b", permit=pass_b["窗口凭证"]))
        self.assertEqual(lease_b["窗口编号"], "B")
        self.assertEqual(lease_b["id"], next(j["id"] for j in jobs() if j["reference"] == "W-5"))
        windows = {w["窗口编号"]: w for w in list_windows()}
        self.assertEqual(windows["B"]["占额中"], 1)
        # A 的归还额度与 B 的占额互不挪用：B 占满后 B 窗再发凭证被拒。
        with self.assertRaises(HTTPException) as error:
            issue_pass(WindowPassRequest.model_validate(
                {"窗口编号": "B", "目标队列": "Q1"}
            ))
        self.assertEqual(error.exception.status_code, 409)

    def test_queue_mismatch_cannot_touch_window_quota(self):
        self.make_windows()
        # 其他队列的空余额度不能挪来：队列不符直接拒绝，窗口占额不增加。
        with self.assertRaises(HTTPException) as error:
            issue_pass(WindowPassRequest.model_validate(
                {"窗口编号": "A", "目标队列": "Q2"}
            ))
        self.assertEqual(error.exception.status_code, 409)
        windows = {w["窗口编号"]: w for w in list_windows()}
        self.assertEqual(windows["A"]["占额中"], 0)

        enqueue(Delivery(reference="X-1", message="另一队列", queue="Q2"))
        pass_a = issue_pass(WindowPassRequest.model_validate(
            {"窗口编号": "A", "目标队列": "Q1"}
        ))
        # 凭 Q1 窗口的凭证只能领 Q1 的投递，Q2 的投递不会被领走。
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-x", permit=pass_a["窗口凭证"]))
        self.assertEqual(error.exception.status_code, 409)
        # 凭证未被消费，仍可用于同窗口同队列的合规领取。
        self.assertEqual(
            next(p for p in list_passes() if p["窗口凭证"] == pass_a["窗口凭证"])["状态"],
            "有效",
        )
        enqueue(Delivery(reference="X-2", message="本队列任务", queue="Q1"))
        lease = claim(Lease(worker="node-x", permit=pass_a["窗口凭证"]))
        self.assertEqual(lease["id"], next(j["id"] for j in jobs() if j["reference"] == "X-2"))
        # 凭证一次性，重复领取被拒。
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-y", permit=pass_a["窗口凭证"]))
        self.assertEqual(error.exception.status_code, 409)

    def test_ack_window_code_must_match_lease_window(self):
        self.make_windows()
        enqueue(Delivery(reference="W-9", message="任务", queue="Q1"))
        pass_a = issue_pass(WindowPassRequest.model_validate(
            {"窗口编号": "A", "目标队列": "Q1"}
        ))
        lease = claim(Lease(worker="node-a", permit=pass_a["窗口凭证"]))
        # 不能把 A 窗租约的回执记到 B 窗名下。
        with self.assertRaises(HTTPException) as error:
            acknowledge(
                lease["id"],
                Receipt(token=lease["token"], window_code="B"),
            )
        self.assertEqual(error.exception.status_code, 409)
        # 被拒回执没有结算，额度仍处于占额中。
        windows = {w["窗口编号"]: w for w in list_windows()}
        self.assertEqual(windows["A"]["占额中"], 1)
        self.assertEqual(windows["A"]["已结算"], 0)

    def test_released_quota_reused_by_compliant_claim(self):
        self.make_windows()
        enqueue(Delivery(reference="W-1", message="第一笔", queue="Q1"))
        enqueue(Delivery(reference="W-2", message="第二笔", queue="Q1"))
        pass1 = issue_pass(WindowPassRequest.model_validate(
            {"窗口编号": "A", "目标队列": "Q1"}
        ))
        lease1 = claim(Lease(worker="node-a", permit=pass1["窗口凭证"]))
        # 额度被占，发不出第二张凭证。
        with self.assertRaises(HTTPException):
            issue_pass(WindowPassRequest.model_validate(
                {"窗口编号": "A", "目标队列": "Q1"}
            ))
        acknowledge(lease1["id"], Receipt(token=lease1["token"]))
        # 回执释放后，合规领取可以马上用上同一窗口额度。
        pass2 = issue_pass(WindowPassRequest.model_validate(
            {"窗口编号": "A", "目标队列": "Q1"}
        ))
        lease2 = claim(Lease(worker="node-a2", permit=pass2["窗口凭证"]))
        self.assertEqual(lease2["id"], next(j["id"] for j in jobs() if j["reference"] == "W-2"))
        windows = {w["窗口编号"]: w for w in list_windows()}
        self.assertEqual(windows["A"]["占额中"], 1)
        self.assertEqual(windows["A"]["已结算"], 1)

    def test_queued_delivery_requires_permit_legacy_queue_unchanged(self):
        # 无目标队列的历史投递仍走原领取路径，保持旧契约。
        old = enqueue(Delivery(reference="OLD-1", message="历史投递"))
        lease = claim(Lease(worker="node-old"))
        self.assertEqual(lease["id"], old["id"])
        acknowledge(old["id"], Receipt(token=lease["token"]))

        # 带目标队列的投递不能再走无凭证路径。
        enqueue(Delivery(reference="Q-1", message="队列投递", queue="Q1"))
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-z"))
        self.assertEqual(error.exception.status_code, 409)

    def test_unknown_and_tampered_permits_rejected(self):
        self.make_windows()
        enqueue(Delivery(reference="W-7", message="任务", queue="Q1"))
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-a", permit="not-a-real-permit"))
        self.assertEqual(error.exception.status_code, 409)
        # 伪造窗口编号登记不存在的窗口。
        with self.assertRaises(HTTPException) as error:
            issue_pass(WindowPassRequest.model_validate(
                {"窗口编号": "Z", "目标队列": "Q1"}
            ))
        self.assertEqual(error.exception.status_code, 404)
