"""Stored provider options must not be parsed as mobile command tokens."""

import contextlib
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import test_model_identity as identity
from test_qqbot import PEER

from orca_im_bridge import cli, config
from orca_im_bridge.qq import bridge as qq
from orca_im_bridge.weixin import bridge as wx

WINDOW = "sonnet[1m]"
PRESET = {"key": "window", "agent": "claude", "model": WINDOW, "aliases": ["gw"]}


class ChannelConfigTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        for module in (wx, qq):
            self.addCleanup(module.configure, module.SETTINGS)

    def entrypoints(self, model, enabled):
        for channel, module in (("weixin", wx), ("qq", qq)):
            root = self.root / channel
            config.prepare(root)
            path = root / "config.json"
            cfg = config.runtime(channel)
            cfg.update(
                data_dir=str(root),
                bot_home=str(self.root),
                default_agent="codex",
                default_model="window" if enabled else "default",
                worktree_id="folder:example",
                models=[dict(PRESET, model=model)],
            )
            config.save(path, cfg)
            original = path.read_bytes()
            self.assertEqual(config.load(path, channel, env=False), cfg)
            with (
                patch.object(module, "_run_daemon", AsyncMock(return_value=0)) as run,
                patch.object(module, "_ipc_call", AsyncMock(return_value={"ok": True})) as ipc,
                contextlib.redirect_stdout(io.StringIO()) as output,
            ):
                for cmd in ("run", "status", "model"):
                    self.assertEqual(cli.channel_main(channel, ["--config", str(path), cmd]), 0)
                    self.assertEqual(module.DEFAULT_MODEL_KEY, cfg["default_model"])
                    self.assertEqual(module.resolve_model_spec("gw").model, model)
                run.assert_awaited_once()
                ipc.assert_awaited_once()
                self.assertIn(model, output.getvalue())
            self.assertEqual(path.read_bytes(), original)

    def test_unused_window_does_not_disable_run_status_or_model(self):
        self.entrypoints(WINDOW, False)

    def test_active_window_does_not_disable_run_status_or_model(self):
        self.entrypoints("opus[1m]", True)

    def test_legacy_values_round_trip_without_changing_command_syntax(self):
        for model in ("org/model@v2:fast[128K]", "区域 模型 2", "vendor/release#v4=2", "x" * 256):
            self.entrypoints(model, False)
            self.assertIsNone(config.resolve("agent:" + model, {}))
        self.assertIsNone(config.resolve("claude:" + WINDOW, {}))
        self.assertIsNone(config.resolve("agent:demo:high:extra", {}))
        split = config.resolve("agent:demo:high", {})
        self.assertEqual((split.model, split.effort), ("demo", "high"))

    def test_unsafe_and_malformed_settings_still_fail_before_daemon(self):
        root = self.root / "weixin"
        config.prepare(root)
        path = root / "config.json"
        cfg = dict(config.runtime("weixin"), data_dir=str(root))
        with patch.object(wx, "_run_daemon", AsyncMock()) as run:
            for bad in (
                False,
                42,
                [],
                {},
                " ",
                " name",
                "name ",
                "--flag",
                "id:--flag",
                "a::b",
                "a --option",
                "a\nb",
                "a\0b",
                "a\u200bb",
                "a\u202eb",
                "x;echo",
                "a&b",
                "%PATH%",
                "a|b",
                "[WX_FILE:/unexpected]",
                "x" * 257,
                "🌏" * 129,
            ):
                cfg["models"] = [dict(PRESET, model=bad)]
                config.save(path, cfg)
                with self.subTest(value=bad), self.assertRaises(cli.StartupError):
                    cli.channel_main("weixin", ["--config", str(path), "run"])
            for malformed in (
                [PRESET, PRESET],
                [dict(PRESET, aliases=["default"])],
                [dict(PRESET, model="", effort="high")],
                [dict(PRESET, effort="bad\nvalue")],
            ):
                cfg["models"] = malformed
                config.save(path, cfg)
                with self.assertRaises(ValueError):
                    config.load(path, "weixin")
            run.assert_not_awaited()


class WindowRoutingTests(unittest.IsolatedAsyncioTestCase):
    app = identity.IdentityTests.app
    send = identity.IdentityTests.send
    cleanup_tasks = identity.IdentityTests.cleanup_tasks
    drain = identity.IdentityTests.drain
    gateway = identity.IdentityTests.gateway
    reset_trace = identity.IdentityTests.reset_trace
    no_dispatch = identity.IdentityTests.no_dispatch
    writes = identity.IdentityTests.writes

    def setUp(self):
        identity.IdentityTests.setUp(self)
        r = self.runtime
        r.rows[0]["agent"] = "codex"
        r.rows[1]["agent"] = "claude"
        self.rows = [
            {"id": WINDOW, "isDefault": True, "label": "Sonnet"},
            {"id": "sonnet", "label": "Sonnet"},
        ]
        self.aliases = {}
        cli_call, rpc = r.cli, r.native

        async def catalog(*args, **kwargs):
            result = await cli_call(*args, **kwargs)
            data = result.get("result", {})
            if args[:2] == ("agent", "installed"):
                data["agents"] = [{"id": "codex"}, {"id": "claude"}]
            if args[:4] == ("agent", "models", "--agent", "claude"):
                data.update(agent="claude", models=self.rows)
            if args[:4] == ("agent", "launch", "--agent", "claude"):
                pane = r.chats[data["outcome"]["sessionId"]]
                requested = args[args.index("--model") + 1] if "--model" in args else WINDOW
                self.launched[pane] = "claude", self.aliases.get(requested, requested)
            return result

        async def options(method, params, **kwargs):
            result = await rpc(method, params, **kwargs)
            if method == "agentSession.options":
                pane = params["sessionId"]
                result.update(sessionId=pane, agent=self.launched[pane][0])
            return result

        r.cli, r.native = catalog, options

    def channels(self, preset=PRESET, *, enabled=False):
        for app, module in zip(self.apps, (wx, qq)):
            cfg = dict(app.config, default_agent="codex", default_model="window" if enabled else "default")
            cfg["models"] = [preset] if preset else []
            module.configure(cfg)
            yield self.app(module, cfg), module

    def delivered(self, app, text, model=WINDOW, *, bot=0):
        home, pane, body = self.runtime.sent()[-1]
        self.assertEqual(home, self.runtime.trees[bot]["path"])
        self.assertEqual(self.launched[pane], ("codex" if model == "codex-demo" else "claude", model))
        self.assertEqual(body.splitlines()[-1], text)
        self.assertEqual(app.sender.send_text.await_args.args[1], "answer")
        return pane

    async def test_existing_codex_chat_ignores_unused_window_preset(self):
        for app, module in self.channels():
            self.runtime.seed("old")
            self.launched["pane-old"] = "codex", "codex-demo"
            app.store.peer(PEER)["sessions"]["default"] = "old"
            app.store.save()
            self.reset_trace()
            for text in ("first", "restarted"):
                app = self.app(module, app.config)
                await self.send(app, text)
                self.assertEqual(self.delivered(app, text, "codex-demo"), "pane-old")
            self.assertFalse(self.runtime.launches())

    async def test_unavailable_saved_effort_blocks_only_its_own_target(self):
        # Older settings can exceed the execution schema's 64-unit bound.
        for app, module in self.channels(dict(PRESET, effort="f" * 65)):
            await self.send(app, "healthy")
            pane = self.delivered(app, "healthy", "codex-demo")
            before = app.store.path.read_bytes()
            self.reset_trace()
            self.assertIn("/new", await self.send(app, "/m gw do-not-send"))
            self.assertFalse((await app._dispatch_ipc("switch_model", {"model": "gw"}))["ok"])
            self.no_dispatch()
            self.assertEqual(app.store.path.read_bytes(), before)
            app = self.app(module, app.config)
            await self.send(app, "still-healthy")
            self.assertEqual(self.delivered(app, "still-healthy", "codex-demo"), pane)

    async def test_active_window_restores_legacy_chat_and_rebuilds_exact_id(self):
        for app, module in self.channels(enabled=True):
            self.runtime.seed("old")
            self.launched["pane-old"] = "claude", WINDOW
            app.store.peer(PEER)["sessions"]["window"] = "old"
            app.store.save()
            self.reset_trace()
            app = self.app(module, app.config)
            await self.send(app, "old-user")
            self.assertEqual(self.delivered(app, "old-user"), "pane-old")
            self.assertIn("1. Sonnet[1m]", await self.send(app, "/model"))
            await self.send(app, "/new gw fresh")
            pane = self.delivered(app, "fresh")
            self.assertNotEqual(pane, "pane-old")
            self.assertEqual(self.runtime.launches()[-1][1][-2:], ("--model", WINDOW))
            app = self.app(module, app.config)
            await self.send(app, "again")
            self.assertEqual(self.delivered(app, "again"), pane)
            self.assertEqual(len(self.runtime.launches()), 1)

    async def test_menu_window_and_plain_model_are_distinct_after_restart(self):
        for app, module in self.channels(None):
            self.reset_trace()
            async with self.gateway(app) as (submit, flush):
                submit("/model")
                await flush()
                menu = app.sender.send_text.await_args.args[1]
                self.assertIn("2. Sonnet[1m]\n3. Sonnet", menu)
                submit("/m claude:sonnet[1m] never")
                await flush()
                self.assertIn("未识别", app.sender.send_text.await_args.args[1])
                self.no_dispatch()
                submit("/model ２ window")
                await flush()
                first = self.delivered(app, "window")
            self.assertEqual(self.runtime.launches()[-1][1][-2:], ("--model", WINDOW))
            await self.send(app, "/m 3 plain")
            self.assertNotEqual(self.delivered(app, "plain", "sonnet"), first)
            app = self.app(module, app.config)
            await self.send(app, "/model")
            await self.send(app, "/m 2 back")
            self.assertEqual(self.delivered(app, "back"), first)
            self.assertEqual(len(self.runtime.launches()), 2)
            self.assertNotIn("never", str(self.runtime.sent()))

    async def test_invalid_catalog_options_do_not_become_launchable_choices(self):
        self.rows.extend(
            [
                {"id": "injected", "resolvedModel": "sonnet\n[1m]"},
                {"id": "malformed", "defaultEffort": "--flag"},
                {"id": "oversized", "defaultEffort": "z" * 65},
            ]
        )
        for app, _ in self.channels(None):
            self.reset_trace()
            menu = await self.send(app, "/model")
            self.assertIn("2. Sonnet[1m]\n3. Sonnet", menu)
            for row in self.rows[2:]:
                self.assertNotIn(row["id"], menu)
            self.assertIn("超出范围", await self.send(app, "/m 4 never"))
            self.no_dispatch()
            await self.send(app, "/m 2 safe")
            self.delivered(app, "safe")

    async def test_bot_default_reuses_window_without_cross_bot_handoff(self):
        for app, module in self.channels(None):
            self.reset_trace()
            await self.send(app, "original")
            source = self.delivered(app, "original", "codex-demo")
            await self.send(app, "/bot 工作 助手 switched")
            target = self.delivered(app, "switched", bot=1)
            self.assertNotIn("--model", self.runtime.launches()[-1][1])
            app = self.app(module, app.config)
            await self.send(app, "resumed")
            self.assertEqual(self.delivered(app, "resumed", bot=1), target)
            await self.send(app, "/b Alpha returned")
            self.assertEqual(self.delivered(app, "returned", "codex-demo"), source)
            self.assertNotIn("switched", self.runtime.sent()[-1][2])
            self.assertFalse(any(c[:2] == ("agent", "read") for _, c in self.runtime.commands))

    async def test_unique_alias_rejects_changed_suffix_and_agent_before_handoff(self):
        r = self.runtime
        self.aliases["moving"] = WINDOW
        self.rows = [{"id": "moving", "resolvedModel": WINDOW, "isDefault": True}]
        for app, module in self.channels(dict(PRESET, model="moving")):
            await self.send(app, "/m gw warm")
            target = self.delivered(app, "warm")
            self.assertEqual(r.launches()[-1][1][-2:], ("--model", "moving"))
            await self.send(app, "/m default source-only")
            source = self.delivered(app, "source-only", "codex-demo")
            app = self.app(module, app.config)
            before = app.store.path.read_bytes()
            for wrong in (
                ("claude", "sonnet"),
                ("claude", "sonnet[200k]"),
                ("claude", "Sonnet[1m]"),
                ("codex", WINDOW),
            ):
                self.launched[target] = wrong
                self.assertIn("2. moving[1m]", await self.send(app, "/model"))
                self.reset_trace()
                self.assertIn("/new", await self.send(app, "/m 2 private"))
                self.no_dispatch()
                self.assertEqual(app.store.path.read_bytes(), before)
            self.launched[target] = "claude", WINDOW
            await self.send(app, "/m gw restored")
            self.assertEqual(self.delivered(app, "restored"), target)
            self.assertIn("source-only", r.sent()[-1][2])
            self.assertNotIn("private", r.sent()[-1][2])
            self.assertEqual(
                [r.chats[c[2].split(":")[1]] for _, c in r.commands if c[:2] == ("agent", "read")], [source]
            )

    async def test_changed_active_window_pauses_until_explicit_new(self):
        for app, module in self.channels(enabled=True):
            await self.send(app, "seed")
            pane = self.delivered(app, "seed")
            self.launched[pane] = "claude", "sonnet"
            app = self.app(module, app.config)
            self.reset_trace()
            self.assertIn("/new", await self.send(app, "blocked"))
            app = self.app(module, app.config)
            self.assertIn("/new", await self.send(app, "still-blocked"))
            self.no_dispatch()
            await self.send(app, "/new window repaired")
            self.assertNotEqual(self.delivered(app, "repaired"), pane)
            self.assertNotIn("blocked", self.runtime.sent()[-1][2])

    async def test_legacy_provider_format_and_long_id_round_trip_as_one_argument(self):
        for model in ("vendor/name@release:fast[128K]", "模型 演示 v2", "a" * 256):
            for app, module in self.channels(dict(PRESET, model=model)):
                self.reset_trace()
                await self.send(app, "/new gw typed")
                pane = self.delivered(app, "typed", model)
                self.assertEqual(self.runtime.launches()[-1][1][-2:], ("--model", model))
                app = self.app(module, app.config)
                await self.send(app, "again")
                self.assertEqual(self.delivered(app, "again", model), pane)
