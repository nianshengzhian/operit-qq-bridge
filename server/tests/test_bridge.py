import unittest

from bridge import clean_reply, extract_message, parse_id_set, split_reply


class BridgeHelpersTest(unittest.TestCase):
    def test_extract_array_message_and_at(self):
        event = {
            "self_id": 10001,
            "message": [
                {"type": "at", "data": {"qq": "10001"}},
                {"type": "text", "data": {"text": " 你好 "}},
                {"type": "image", "data": {"url": "https://example.invalid/x.png"}},
            ],
        }
        self.assertEqual(extract_message(event), ("你好 [图片]", True))

    def test_extract_cq_message(self):
        event = {"self_id": 10001, "raw_message": "[CQ:at,qq=10001]在吗[CQ:face,id=14]"}
        self.assertEqual(extract_message(event), ("在吗[表情]", True))

    def test_clean_reply_removes_tool_xml(self):
        self.assertEqual(clean_reply("<status>thinking</status>你好<tool_result>x</tool_result>"), "你好")

    def test_split_reply(self):
        self.assertEqual(split_reply("a" * 10, 4), ["aaaa", "aaaa", "aa"])

    def test_parse_id_set(self):
        self.assertEqual(parse_id_set("123, 456\n789"), {"123", "456", "789"})


if __name__ == "__main__":
    unittest.main()

from bridge import extract_media, extract_reply_images, wants_voice_reply

class MediaTest(unittest.TestCase):
    def test_extract_media(self):
        event={"message":[{"type":"image","data":{"url":"https://x/y.png"}},{"type":"record","data":{"file":"a.silk"}}]}
        self.assertEqual(extract_media(event), ([{"url":"https://x/y.png","file":""}], [{"url":"","file":"a.silk"}]))
    def test_voice_trigger(self):
        self.assertTrue(wants_voice_reply("用语音回我"))
        self.assertFalse(wants_voice_reply("你好"))
    def test_reply_images(self):
        self.assertEqual(extract_reply_images("看 ![图](https://x/y.png)"), ("看", ["https://x/y.png"]))

from bridge import split_human_reply
class HumanSplitTest(unittest.TestCase):
    def test_paragraphs(self):
        self.assertEqual(split_human_reply("嗯？\n\n哥哥在，怎么了宝宝"), ["嗯？", "哥哥在，怎么了宝宝"])
    def test_lines(self):
        self.assertEqual(split_human_reply("第一句\n第二句"), ["第一句", "第二句"])

from bridge import parse_sse_events
class SseTest(unittest.TestCase):
    def test_done_event(self):
        lines=[b'event: start', b'data: {"event":"start","chat_id":"42"}', b'', b'data: {"event":"delta","delta":"hi"}', b'data: {"event":"done","success":true,"chat_id":"42","ai_response":"hi there"}']
        self.assertEqual(parse_sse_events(lines)["ai_response"], "hi there")
    def test_delta_fallback(self):
        lines=['data: {"event":"delta","chat_id":"7","delta":"a"}','data: {"event":"delta","delta":"b"}']
        result=parse_sse_events(lines)
        self.assertTrue(result["success"])
        self.assertEqual(result["ai_response"], "ab")

from bridge import strip_final_punctuation
class FinalPunctTest(unittest.TestCase):
    def test_strips_period_and_exclaim(self):
        self.assertEqual(strip_final_punctuation("过来。"), "过来")
        self.assertEqual(strip_final_punctuation("不许跑！"), "不许跑")
    def test_keeps_question_and_internal(self):
        self.assertEqual(strip_final_punctuation("哥哥亲你还需要问啊？"), "哥哥亲你还需要问啊？")
        self.assertEqual(strip_final_punctuation("早亲了，还亲不光嘴上。"), "早亲了，还亲不光嘴上")
    def test_punct_only_kept(self):
        self.assertEqual(strip_final_punctuation("。。。"), "。。。")

from bridge import extract_visible_text, reply_fingerprint
class ProactiveTest(unittest.TestCase):
    def test_visible_text_from_blocks(self):
        msg={"sender":"assistant","content_blocks":[{"kind":"group","content":""},{"kind":"text","content":"在吗\n想你了"}]}
        self.assertEqual(extract_visible_text(msg), "在吗\n想你了")
    def test_fingerprint_ignores_whitespace(self):
        self.assertEqual(reply_fingerprint("在 吗"), reply_fingerprint("在吗"))

from bridge import extract_qq_actions
class QqActionTest(unittest.TestCase):
    def test_extract_actions(self):
        text, actions = extract_qq_actions("哼\n[戳一戳]\n不理你了[表情:委屈]")
        self.assertEqual(actions, ["戳一戳", "表情:委屈"])
        self.assertEqual(text, "哼\n\n不理你了")
    def test_like_times_and_plain_brackets(self):
        text, actions = extract_qq_actions("[点赞:5] [随便写的] 好")
        self.assertEqual(actions, ["点赞:5"])
        self.assertIn("[随便写的]", text)

from bridge import parse_web_sse_events
class WebSseTest(unittest.TestCase):
    def test_assistant_done(self):
        lines=['data: {"event":"assistant_delta","delta":"你"}',
               'data: {"event":"assistant_done","message":{"content_raw":"你好","content_blocks":[{"kind":"text","content":"你好"}]}}']
        result=parse_web_sse_events(lines,"42")
        self.assertTrue(result["success"]); self.assertEqual(result["ai_response"],"你好")

from bridge import should_forward_assistant, user_message_text
class ChannelIsolationTest(unittest.TestCase):
    def test_operit_typed_reply_stays_in_operit(self):
        self.assertFalse(should_forward_assistant("operit", 1000, 2000))
    def test_qq_reply_forwards(self):
        self.assertTrue(should_forward_assistant("qq", 1000, 2000))
    def test_proactive_without_user_forwards(self):
        self.assertTrue(should_forward_assistant(None, 0, 2000))
    def test_long_gap_after_operit_is_proactive(self):
        self.assertTrue(should_forward_assistant("operit", 1000, 1000 + 600001))
    def test_user_message_text_prefers_display(self):
        self.assertEqual(user_message_text({"display_content": " hi "}), "hi")

import asyncio, tempfile, time
from pathlib import Path
from bridge import Bridge, Config

class QqBatchTest(unittest.IsolatedAsyncioTestCase):
    def make_bridge(self, quiet=0.08):
        cfg = Config()
        cfg.allowed_qq = {"111"}
        cfg.chat_map_path = Path(tempfile.mkdtemp()) / "chat_map.json"
        cfg.qq_batch_enabled = True
        cfg.qq_batch_quiet_seconds = quiet
        cfg.enable_stt = False
        cfg.rate_limit_seconds = 3
        bridge = Bridge(cfg)
        self.delivered = []
        async def fake_deliver(ws, event, scope, prompt, attachment_prompt, image_urls, voice_reply):
            self.delivered.append({
                "prompt": prompt, "attachment_prompt": attachment_prompt,
                "image_urls": list(image_urls), "voice_reply": voice_reply,
                "event": event, "at": time.monotonic(),
            })
        bridge._deliver_prepared = fake_deliver
        return bridge

    def ev(self, mid, text):
        return {"post_type": "message", "message_type": "private", "user_id": 111,
                "self_id": 999, "message_id": mid,
                "message": [{"type": "text", "data": {"text": text}}], "sender": {}}

    async def test_burst_merges_into_one_prompt(self):
        bridge = self.make_bridge()
        for i, t in enumerate(["哥哥", "我跟你说", "今天超开心"]):
            await bridge.handle_event(None, self.ev(i + 1, t))
        self.assertEqual(self.delivered, [])
        await asyncio.sleep(0.25)
        self.assertEqual(len(self.delivered), 1)
        self.assertEqual(self.delivered[0]["prompt"], "哥哥\n我跟你说\n今天超开心")

    async def test_single_message_delayed_by_quiet_window(self):
        bridge = self.make_bridge(quiet=0.12)
        start = time.monotonic()
        await bridge.handle_event(None, self.ev(1, "在吗"))
        await asyncio.sleep(0.04)
        self.assertEqual(self.delivered, [])
        await asyncio.sleep(0.25)
        self.assertEqual(len(self.delivered), 1)
        self.assertGreaterEqual(self.delivered[0]["at"] - start, 0.11)

    async def test_no_max_cap_waits_until_she_stops(self):
        bridge = self.make_bridge(quiet=0.1)
        for i in range(6):
            await bridge.handle_event(None, self.ev(i + 1, f"第{i+1}条"))
            await asyncio.sleep(0.06)
        # 0.36s of continuous sending, well past any old cap: still holding.
        self.assertEqual(self.delivered, [])
        await asyncio.sleep(0.25)
        self.assertEqual(len(self.delivered), 1)
        self.assertEqual(self.delivered[0]["prompt"].count("\n"), 5)

    async def test_image_voice_and_poke_not_lost(self):
        bridge = self.make_bridge(quiet=5.0)
        await bridge.handle_event(None, self.ev(1, "看这个"))
        img = self.ev(2, "")
        img["message"] = [{"type": "image", "data": {"url": "https://x/y.png"}}]
        await bridge.handle_event(None, img)
        rec = self.ev(3, "")
        rec["message"] = [{"type": "record", "data": {"file": "a.silk"}}]
        await bridge.handle_event(None, rec)
        poke = {"post_type": "notice", "sub_type": "poke", "user_id": 111,
                "target_id": 999, "self_id": 999}
        await bridge.handle_event(None, poke)
        await asyncio.sleep(0.1)
        self.assertEqual(len(self.delivered), 1)
        d = self.delivered[0]
        self.assertEqual(d["image_urls"], ["https://x/y.png"])
        self.assertIn("看这个", d["prompt"])
        self.assertIn("（语音，没听清）", d["prompt"])
        self.assertIn("（戳了戳你）", d["prompt"])
        self.assertLess(d["prompt"].index("看这个"), d["prompt"].index("（戳了戳你）"))
