"""Exercise full provider IDs through both gateways, persistence and actual send envelopes."""

import json
import unittest

import test_model_identity as identity
from test_qqbot import PEER

from orca_im_bridge import config, mobile
from orca_im_bridge.qq import bridge as qq
from orca_im_bridge.weixin import bridge as wx

AGENT = "antigravity"
FAMILY = "gemini-demo"
HIGH = FAMILY + ":high"
LOW = FAMILY + ":low"


class FullModelTests(unittest.IsolatedAsyncioTestCase):
    app = identity.IdentityTests.app
    cleanup_tasks = identity.IdentityTests.cleanup_tasks
    drain = identity.IdentityTests.drain
    gateway = identity.IdentityTests.gateway
    send = identity.IdentityTests.send
    reset_trace = identity.IdentityTests.reset_trace
    no_dispatch = identity.IdentityTests.no_dispatch
    writes = identity.IdentityTests.writes
    park = identity.IdentityTests.park

    def setUp(self):
        identity.IdentityTests.setUp(self)
        r = self.runtime
        r.rows[1]["agent"] = AGENT
        self.models = [{"id": HIGH, "isDefault": True, "efforts": []}]
        self.default = HIGH, None
        self.aliases = {}
        self.efforts = {}
        cli, native = r.cli, r.native

        async def catalog(*args, **kwargs):
            result = await cli(*args, **kwargs)
            data = result.get("result", {})
            if args[:2] == ("agent", "installed"):
                data["agents"] = [{"id": "codex"}, {"id": AGENT}]
            if args[:4] == ("agent", "models", "--agent", AGENT):
                data.update(agent=AGENT, models=self.models)
            if args[:4] == ("agent", "launch", "--agent", AGENT):
                pane = r.chats[data["outcome"]["sessionId"]]
                model, effort = self.default
                if "--model" in args:
                    model = args[args.index("--model") + 1]
                    effort = args[args.index("--effort") + 1] if "--effort" in args else None
                self.launched[pane] = AGENT, self.aliases.get(model, model)
                self.efforts[pane] = effort
            return result

        async def options(method, params, **kwargs):
            result = await native(method, params, **kwargs)
            if method == "agentSession.options":
                pane = params["sessionId"]
                agent, model = self.launched[pane]
                result.update(sessionId=pane, agent=agent, current={"model": model})
                if agent == AGENT:
                    result["models"] = self.models
                if self.efforts.get(pane):
                    result["current"]["effort"] = self.efforts[pane]
            return result

        r.cli, r.native = catalog, options

    def channels(self, *, original=False, preset=None):
        for app, module in zip(self.apps, (wx, qq)):
            cfg = app.config.copy()
            if original:
                self.runtime.rows[0]["agent"] = AGENT
                cfg.update(default_agent=AGENT, default_model="gateway" if preset else "default")
            if preset:
                cfg["models"] = [
                    {"key": "codex", "agent": "codex"},
                    {"key": "gateway", "agent": AGENT, "model": preset, "aliases": ["gw"]},
                ]
            yield self.app(module, cfg), module

    def delivered(self, app, text, model=HIGH, effort=None):
        self.assertEqual(app.sender.send_text.await_args.args[1], "answer")
        home, pane, body = self.runtime.sent()[-1]
        self.assertEqual(home, self.runtime.trees[0 if app.store.original(PEER) else 1]["path"])
        self.assertEqual(self.launched[pane], (AGENT, model))
        self.assertEqual(self.efforts.get(pane), effort)
        self.assertEqual(body.splitlines()[-1], text)
        return pane

    def assert_launch(self, model, effort=None):
        args = self.runtime.launches()[-1][1]
        self.assertEqual(args[args.index("--agent") + 1], AGENT)
        wanted = ("--model", model) + (("--effort", effort) if effort else ())
        self.assertEqual(args[args.index("--model") :], wanted)

    async def legacy(self, preset):
        for app, module in self.channels(original=True, preset=preset):
            self.runtime.seed("old")
            self.launched["pane-old"] = AGENT, HIGH
            key = app.config["default_model"]
            app.store.peer(PEER)["sessions"][key] = "old"
            app.store.save()
            self.reset_trace()
            for text in ("first", "again"):
                app = self.app(module, app.config)
                await self.send(app, text)
                self.assertEqual(self.delivered(app, text), "pane-old")
            self.assertFalse(self.runtime.launches())
            binding = json.loads(app.store.path.read_bytes())["peers"][PEER]["model_bindings"][key]
            self.assertEqual(binding["model"], HIGH)
            self.assertIn("1. " + HIGH, await self.send(app, "/model"))
            await self.send(app, "/new " + key + " fresh")
            self.assertNotEqual(self.delivered(app, "fresh"), "pane-old")
            if preset:
                self.assert_launch(HIGH)
            else:
                self.assertNotIn("--model", self.runtime.launches()[-1][1])
            self.assertEqual(len(self.runtime.sent()), 3)

    async def test_original_default_survives_restart_and_new(self):
        await self.legacy(None)

    async def test_exact_preset_survives_restart_and_new(self):
        await self.legacy(HIGH)

    async def test_first_bot_prompt_and_retry_share_one_chat(self):
        for app, module in self.channels():
            self.reset_trace()
            async with self.gateway(app) as (submit, flush):
                submit("/b 工作 助手 first")
                await flush()
                first = self.delivered(app, "first")
                submit("/bot 工作 助手 retry")
                await flush()
                self.assertEqual(self.delivered(app, "retry"), first)
            self.assertEqual(len(self.runtime.launches()), 1)
            app = self.app(module, app.config)
            self.assertIn("1. " + HIGH, await self.send(app, "/model"))
            await self.send(app, "/new 1 fresh")
            self.assert_launch(HIGH)
            self.assertNotEqual(self.delivered(app, "fresh"), first)

    async def test_numbered_id_never_reparses_as_typed_effort(self):
        for app, module in self.channels():
            self.reset_trace()
            async with self.gateway(app) as (submit, flush):
                submit("/model")
                await flush()
                self.assertIn("2. " + HIGH, app.sender.send_text.await_args.args[1])
                submit("/m ２ full")
                await flush()
            raw = self.delivered(app, "full")
            self.assert_launch(HIGH)
            app = self.app(module, app.config)
            spec = app.store.get_active_spec(PEER)
            self.assertEqual((spec.model, spec.effort), (HIGH, None))
            self.assertIsNone(config.resolve(spec.key, {}))
            await self.send(app, "reloaded")
            self.assertEqual(self.delivered(app, "reloaded"), raw)
            count = len(self.runtime.sent())
            for token in (spec.key, f"{AGENT}:{HIGH}:low", f"{AGENT}:--bad:high"):
                self.assertIn("未识别", await self.send(app, "/m " + token + " never"))
            self.assertEqual(len(self.runtime.sent()), count)
            await self.send(app, f"/m {AGENT}:{FAMILY}:high split")
            self.assert_launch(FAMILY, "high")
            split = self.delivered(app, "split", FAMILY, "high")
            self.assertNotEqual(split, raw)
            self.assertNotEqual(spec.key, app.store.get_active_spec(PEER).key)
            app = self.app(module, app.config)
            await self.send(app, "/model")
            await self.send(app, "/m 2 return")
            self.assertEqual(self.delivered(app, "return"), raw)
            self.assertEqual(len(self.runtime.launches()), 2)

    async def test_split_family_reuses_and_rebuilds_with_explicit_effort(self):
        self.models = [
            {
                "id": FAMILY,
                "isDefault": True,
                "levelVariants": True,
                "efforts": [{"value": "low"}, {"value": "high"}],
            }
        ]
        self.default = FAMILY, "high"
        for app, module in self.channels(original=True):
            await self.send(app, "first")
            pane = self.delivered(app, "first", FAMILY, "high")
            self.assertIn("1. gemini-demo (High)", await self.send(app, "/model"))
            await self.send(app, "/m 1 same")
            self.assertEqual(self.delivered(app, "same", FAMILY, "high"), pane)
            app = self.app(module, app.config)
            self.efforts[pane] = "low"
            self.reset_trace()
            self.assertIn("/new", await self.send(app, "wrong-level"))
            self.no_dispatch()
            await self.send(app, f"/new {AGENT}:{FAMILY}:high repaired")
            self.assert_launch(FAMILY, "high")
            self.delivered(app, "repaired", FAMILY, "high")
            app = self.app(module, app.config)
            await self.send(app, "/model")
            await self.send(app, "/new 1 same-level")
            self.assert_launch(FAMILY, "high")
            self.delivered(app, "same-level", FAMILY, "high")

    async def test_alias_lookup_and_receipt_preserve_resolved_id(self):
        self.models = [{"id": "moving", "resolvedModel": HIGH, "isDefault": True}, {"id": HIGH}]
        self.aliases["moving"] = HIGH
        for app, module in self.channels(preset="moving"):
            self.reset_trace()
            await self.send(app, "source")
            self.assertEqual(await self.send(app, "/m gw by-alias"), "answer")
            self.assert_launch("moving")
            pane = self.delivered(app, "by-alias")
            self.assertIn("source", self.runtime.sent()[-1][2])
            await self.send(app, "/m codex")
            app = self.app(module, app.config)
            menu = await self.send(app, "/model")
            self.assertIn("2. moving", menu)
            self.assertNotIn("3. " + HIGH, menu)
            await self.send(app, "/model 2 by-number")
            self.assertEqual(self.delivered(app, "by-number"), pane)
            self.assertEqual(len(self.runtime.launches()), 2)

    async def test_unverified_suffix_is_never_a_model_alias(self):
        for app, module in self.channels(preset=HIGH):
            await self.send(app, "history-at-source")
            before = app.store.path.read_bytes()
            for wrong in (LOW, FAMILY, "gemini-demo:HIGH", HIGH + ":extra", "gemini-demo-high"):
                self.aliases[HIGH] = wrong
                self.reset_trace()
                self.assertIn("/new", await self.send(app, "/m gateway private"))
                self.assertFalse(self.writes())
                self.assertFalse(any(c[:2] == ("agent", "read") for _, c in self.runtime.commands))
                self.assertEqual(app.store.path.read_bytes(), before)
            self.aliases.clear()
            await self.send(app, "/m gw approved")
            self.delivered(app, "approved")
            self.assertNotIn("private", self.runtime.sent()[-1][2])

    async def test_menu_alias_does_not_follow_a_later_catalog(self):
        for app, module in self.channels(preset="moving"):
            self.models = [{"id": "moving", "resolvedModel": HIGH, "isDefault": True}]
            await self.send(app, "source")
            self.assertIn("2. moving", await self.send(app, "/model"))
            self.models = [{"id": "moving", "resolvedModel": LOW, "isDefault": True}]
            self.aliases["moving"] = LOW
            self.reset_trace()
            self.assertIn("/new", await self.send(app, "/m 2 rejected"))
            self.assertFalse(self.writes())
            self.assertFalse(any(c[:2] == ("agent", "read") for _, c in self.runtime.commands))
            await self.send(app, "/model")
            await self.send(app, "/m 2 allowed")
            self.delivered(app, "allowed", LOW)

    async def test_full_id_or_agent_drift_rejects_reuse_before_handoff(self):
        for app, module in self.channels(preset=HIGH):
            await self.send(app, "/m gw initial")
            pane = self.delivered(app, "initial")
            await self.send(app, "/m codex history-at-source")
            app = self.app(module, app.config)
            before = app.store.path.read_bytes()
            self.reset_trace()
            for wrong in ((AGENT, LOW), ("codex", HIGH)):
                self.launched[pane] = wrong
                self.assertIn("/new", await self.send(app, "/m gw never-sent"))
                self.no_dispatch()
                self.assertEqual(app.store.path.read_bytes(), before)
            self.launched[pane] = (AGENT, HIGH)
            await self.send(app, "/m gw valid")
            self.assertEqual(self.delivered(app, "valid"), pane)
            self.assertIn("history-at-source", self.runtime.sent()[-1][2])
            self.assertNotIn("never-sent", self.runtime.sent()[-1][2])

    async def test_live_model_must_be_safe_and_exact(self):
        for app, module in self.channels(original=True):
            await self.send(app, "source")
            pane = self.delivered(app, "source")
            self.reset_trace()
            for invalid in (False, "bad\nid", "a\u200b:b", "x" * 201, LOW):
                self.launched[pane] = (AGENT, invalid)
                notice = await self.send(app, "do-not-send")
                self.assertIn("未发送", notice)
                self.assertIn("/new" if config.model_id(invalid) else "自动复查", notice)
                self.no_dispatch()
                self.launched[pane] = (AGENT, HIGH)
                await self.send(app, "/m default")
                self.reset_trace()
            await self.send(app, "valid")
            self.assertEqual(self.delivered(app, "valid"), pane)

    async def test_ambiguous_alias_rows_are_not_numbered_or_trusted(self):
        self.models = [
            {"id": "moving", "resolvedModel": HIGH, "label": "ambiguous-high"},
            {"id": "moving", "resolvedModel": LOW, "label": "ambiguous-low"},
            {"id": "unsafe", "resolvedModel": "bad\ncontrol"},
            {"id": "good", "resolvedModel": HIGH, "label": "unique-high"},
            {"id": "other", "resolvedModel": LOW, "label": "unique-low"},
        ]
        self.aliases.update(moving=HIGH, good=HIGH, other=LOW)
        for app, module in self.channels(preset="moving"):
            await self.send(app, "source")
            self.reset_trace()
            self.assertIn("/new", await self.send(app, "/m gw not-approved"))
            self.assertFalse(self.writes())
            self.assertFalse(any(c[:2] == ("agent", "read") for _, c in self.runtime.commands))
            menu = await self.send(app, "/model")
            self.assertNotRegex(menu, "ambiguous|unsafe|control")
            self.assertIn("2. unique-high", menu)
            self.assertIn("3. unique-low", menu)
            await self.send(app, "/m 3 selected")
            self.delivered(app, "selected", LOW)

    async def test_legacy_optional_effort_keeps_the_exact_saved_request(self):
        # Older preset rows may store an empty effort instead of null.
        for app, module in self.channels(original=True, preset="gemini-demo-high"):
            app.config["models"][1]["effort"] = ""
            self.runtime.seed("old")
            self.launched["pane-old"] = AGENT, "gemini-demo-high"
            state = app.store.peer(PEER)
            state["sessions"]["gateway"] = "old"
            state["model_bindings"] = {
                "gateway": {
                    "sid": "old",
                    "request": [AGENT, "gemini-demo-high", ""],
                    "model": "gemini-demo-high",
                }
            }
            app.store.save()
            self.reset_trace()
            app = self.app(module, app.config)
            await self.send(app, "compatible")
            self.assertEqual(self.delivered(app, "compatible", "gemini-demo-high"), "pane-old")
            self.assertFalse(self.runtime.launches())

    async def test_inactive_full_id_queue_recovers_by_number_not_internal_key(self):
        for app, module in self.channels():
            self.assertIn("2. " + HIGH, await self.send(app, "/model"))
            await self.send(app, "/m 2")
            self.assertEqual(app.store.get_active_spec(PEER).model, HIGH)
            item = await self.park(app, module)
            app = self.app(module, app.config)
            await self.send(app, "/m codex")
            notice = await self.send(app, "/b 工作 助手")
            self.assertIn(HIGH, notice)
            self.assertIn("/model", notice)
            self.assertIn("/new 序号", notice)
            self.assertNotIn("::", notice)
            await self.send(app, "/model")
            await self.send(app, "/new 2")
            self.assert_launch(HIGH)
            await self.send(app, "/b 工作 助手 after")
            self.delivered(app, "after")
            self.assertEqual(len(self.runtime.page(item["native"])["queuedMessages"]), 1)


class IdentifierTests(unittest.TestCase):
    def test_command_and_provider_boundaries(self):
        for invalid in (False, 1, [], {}, ":high", "a:", "a::b", "a:--flag", "a\nb", "a\u202eb", "a" * 201):
            with self.assertRaises(ValueError):
                config.model_map(
                    {"default_agent": AGENT, "models": [{"key": "gw", "agent": AGENT, "model": invalid}]}
                )
        for invalid in (
            "agent:--bad",
            "agent::high",
            "agent:model:high:extra",
            "agent:model:\u200b",
            "agent:" + "x" * 201,
        ):
            self.assertIsNone(config.resolve(invalid, {}))
        self.assertEqual(config.model_id("a" * 198 + ":x"), "a" * 198 + ":x")
        self.assertEqual(config.model_id("vendor/path:unknown:2.1+rc"), "vendor/path:unknown:2.1+rc")
        self.assertFalse(config.id_token(HIGH))
        split = config.resolve("agent:vendor/name:high", {})
        self.assertEqual((split.model, split.effort), ("vendor/name", "high"))
        raw = mobile._selection("agent", "vendor/name:high", None, ())
        self.assertNotEqual(raw.key, split.key)
        self.assertIsNone(config.resolve(raw.key, {}))
