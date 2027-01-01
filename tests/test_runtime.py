import asyncio
from dataclasses import FrozenInstanceError
import unittest

from reprise.runtime import (
    ConcurrentExecutionError,
    InvalidJSONError,
    ReplayMismatchError,
    Runtime,
    StepExecutionError,
)
from reprise.storage import InMemoryStore, RecordState


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = InMemoryStore()
        self.runtime = Runtime(self.store)

    async def test_completed_steps_and_run_are_reused(self):
        calls = []

        async def workflow(ctx, order):
            async def validate():
                calls.append("validate")
                return {"valid": True}

            result = await ctx.step("validate", order, validate)
            return result

        self.assertEqual(
            await self.runtime.run("run-1", "order", workflow, {"id": 1}),
            {"valid": True},
        )
        self.assertEqual(
            await Runtime(self.store).run("run-1", "order", workflow, {"id": 1}),
            {"valid": True},
        )
        self.assertEqual(calls, ["validate"])
        self.assertEqual(self.store.get_run("run-1").state, RecordState.COMPLETED)
        self.assertEqual(self.store.get_invocation("run-1", 0).state, RecordState.COMPLETED)

    async def test_incomplete_step_retries_and_completed_prefix_is_reused(self):
        calls = []

        async def workflow(ctx, value):
            async def first():
                calls.append("first")
                return None

            await ctx.step("first", value, first)

            async def second():
                calls.append("second")
                if calls.count("second") == 1:
                    raise RuntimeError("interrupted")
                return 2

            return await ctx.step("second", value, second)

        with self.assertRaisesRegex(RuntimeError, "interrupted"):
            await self.runtime.run("recover", "flow", workflow, {"x": 1})
        self.assertEqual(self.store.get_run("recover").state, RecordState.INCOMPLETE)
        self.assertEqual(self.store.get_invocation("recover", 1).state, RecordState.INCOMPLETE)
        self.assertEqual(await Runtime(self.store).run("recover", "flow", workflow, {"x": 1}), 2)
        self.assertEqual(calls, ["first", "second", "second"])

    async def test_workflow_identity_rejected_before_business_logic(self):
        calls = []

        async def workflow(ctx, value):
            calls.append(value)
            return value

        await self.runtime.run("identity", "flow", workflow, {"a": 1})
        with self.assertRaises(ReplayMismatchError):
            await self.runtime.run("identity", "changed", workflow, {"a": 1})
        with self.assertRaises(ReplayMismatchError):
            await self.runtime.run("identity", "flow", workflow, {"a": 1.0})
        self.assertEqual(calls, [{"a": 1}])
        self.assertEqual(
            await self.runtime.run("identity", "flow", workflow, {"a": 1}), {"a": 1}
        )
        self.assertEqual(calls, [{"a": 1}])

    async def test_sorted_keys_and_utf8_are_canonical(self):
        async def workflow(ctx, value):
            return await ctx.step("é", value, lambda: asyncio.sleep(0, result=value))

        self.assertEqual(
            await self.runtime.run("unicode", "flow", workflow, {"z": 1, "é": 2}),
            {"z": 1, "é": 2},
        )
        self.assertEqual(self.store.get_run("unicode").input_bytes, b'{"z":1,"\xc3\xa9":2}')
        self.assertEqual(
            await self.runtime.run("unicode", "flow", workflow, {"é": 2, "z": 1}),
            {"z": 1, "é": 2},
        )

    async def test_no_step_workflow_and_none_result(self):
        calls = []

        async def workflow(ctx, value):
            calls.append(value)
            return None

        self.assertIsNone(await self.runtime.run("empty", "empty", workflow, {}))
        self.assertIsNone(await Runtime(self.store).run("empty", "empty", workflow, {}))
        self.assertEqual(calls, [{}])

    async def test_loop_ordinals_and_step_mismatches(self):
        async def workflow(ctx, value):
            for item in value:
                await ctx.step("item", item, lambda: asyncio.sleep(0, result=item))
            raise RuntimeError("leave run incomplete")

        with self.assertRaises(RuntimeError):
            await self.runtime.run("loop", "loop", workflow, [1, 2])
        self.assertEqual(self.store.get_invocation("loop", 0).input_bytes, b"1")
        self.assertEqual(self.store.get_invocation("loop", 1).input_bytes, b"2")

        async def changed_name(ctx, value):
            await ctx.step("other", 1, lambda: asyncio.sleep(0))

        with self.assertRaises(ReplayMismatchError):
            await self.runtime.run("loop", "loop", changed_name, [1, 2])

        async def changed_input(ctx, value):
            await ctx.step("item", 1.0, lambda: asyncio.sleep(0))

        with self.assertRaises(ReplayMismatchError):
            await self.runtime.run("loop", "loop", changed_input, [1, 2])

    async def test_premature_return_rejected(self):
        async def original(ctx, value):
            await ctx.step("one", 1, lambda: asyncio.sleep(0, result=1))
            await ctx.step("two", 2, lambda: asyncio.sleep(0, result=2))
            raise RuntimeError("incomplete")

        with self.assertRaises(RuntimeError):
            await self.runtime.run("short", "flow", original, {})

        async def shortened(ctx, value):
            await ctx.step("one", 1, lambda: asyncio.sleep(0, result=9))
            return "done"

        with self.assertRaises(ReplayMismatchError):
            await self.runtime.run("short", "flow", shortened, {})
        self.assertEqual(self.store.get_run("short").state, RecordState.INCOMPLETE)

    async def test_invalid_json_inputs_and_results(self):
        async def no_steps(ctx, value):
            return value

        cyclic = []
        cyclic.append(cyclic)
        for value in (float("nan"), float("inf"), {1: "key"}, (1, 2), {"x": object()}, cyclic, "\ud800"):
            with self.subTest(value=repr(value)):
                with self.assertRaises(InvalidJSONError):
                    await self.runtime.run("bad", "flow", no_steps, value)
        self.assertIsNone(self.store.get_run("bad"))

        async def bad_result(ctx, value):
            return {"bad": float("nan")}

        with self.assertRaises(InvalidJSONError):
            await self.runtime.run("result", "flow", bad_result, None)
        self.assertEqual(self.store.get_run("result").state, RecordState.INCOMPLETE)

        async def bad_step(ctx, value):
            return await ctx.step("bad", {}, lambda: asyncio.sleep(0, result={"x": object()}))

        with self.assertRaises(InvalidJSONError):
            await self.runtime.run("step-result", "flow", bad_step, None)
        self.assertEqual(self.store.get_invocation("step-result", 0).state, RecordState.INCOMPLETE)

    async def test_completed_records_are_immutable(self):
        async def workflow(ctx, value):
            return await ctx.step("one", value, lambda: asyncio.sleep(0, result=None))

        await self.runtime.run("immutable", "flow", workflow, None)
        run = self.store.get_run("immutable")
        invocation = self.store.get_invocation("immutable", 0)
        with self.assertRaises(FrozenInstanceError):
            run.result_bytes = b"false"
        with self.assertRaises(FrozenInstanceError):
            invocation.result_bytes = b"false"
        self.assertEqual(run.result_bytes, b"null")
        self.assertEqual(invocation.result_bytes, b"null")

    async def test_mutation_isolation(self):
        original = {"values": [1]}

        async def workflow(ctx, value):
            value["values"].append(2)

            async def body():
                result = {"items": [1]}
                return result

            return await ctx.step("copy", {"x": [1]}, body)

        result = await self.runtime.run("copy", "flow", workflow, original)
        result["items"].append(99)
        original["values"].append(99)
        self.assertEqual(self.store.get_run("copy").input_bytes, b'{"values":[1]}')
        self.assertEqual(await self.runtime.run("copy", "flow", workflow, {"values": [1]}), {"items": [1]})

    async def test_nested_and_overlapping_step_calls_rejected(self):
        async def nested(ctx, value):
            async def body():
                await ctx.step("inner", None, lambda: asyncio.sleep(0))

            await ctx.step("outer", None, body)

        with self.assertRaises(StepExecutionError):
            await self.runtime.run("nested", "flow", nested, None)

        async def concurrent(ctx, value):
            async def body():
                await asyncio.sleep(0)
                return 1

            return await asyncio.gather(
                ctx.step("a", 1, body), ctx.step("b", 2, body)
            )

        with self.assertRaises(StepExecutionError):
            await self.runtime.run("concurrent", "flow", concurrent, None)

    async def test_overlapping_runs_and_independent_runs(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def waiting(ctx, value):
            entered.set()
            await release.wait()
            return value

        first = asyncio.create_task(self.runtime.run("shared", "flow", waiting, 1))
        await entered.wait()
        with self.assertRaises(ConcurrentExecutionError):
            await Runtime(self.store).run("shared", "flow", waiting, 1)
        self.assertEqual(await Runtime(self.store).run("other", "flow", lambda ctx, value: asyncio.sleep(0, result=value), 2), 2)
        release.set()
        self.assertEqual(await first, 1)

    async def test_guard_released_after_exception_and_cancellation(self):
        async def failing(ctx, value):
            raise RuntimeError("failure")

        with self.assertRaises(RuntimeError):
            await self.runtime.run("failure", "flow", failing, None)
        self.assertEqual(await self.runtime.run("failure", "flow", lambda ctx, value: asyncio.sleep(0, result=1), None), 1)

        entered = asyncio.Event()

        async def waiting(ctx, value):
            entered.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(self.runtime.run("cancel", "flow", waiting, None))
        await entered.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(await self.runtime.run("cancel", "flow", lambda ctx, value: asyncio.sleep(0, result=None), None), None)

    async def test_cancellation_during_step_retains_incomplete_record(self):
        entered = asyncio.Event()

        async def workflow(ctx, value):
            async def body():
                entered.set()
                await asyncio.Event().wait()

            return await ctx.step("wait", None, body)

        task = asyncio.create_task(self.runtime.run("step-cancel", "flow", workflow, None))
        await entered.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.store.get_invocation("step-cancel", 0).state, RecordState.INCOMPLETE)
        self.assertEqual(self.store.get_run("step-cancel").state, RecordState.INCOMPLETE)
        self.assertEqual(
            await Runtime(self.store).run(
                "step-cancel", "flow",
                lambda ctx, value: ctx.step("wait", None, lambda: asyncio.sleep(0, result=3)),
                None,
            ),
            3,
        )


if __name__ == "__main__":
    unittest.main()
