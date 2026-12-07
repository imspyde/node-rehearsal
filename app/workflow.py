"""Rehearsal only: checks machines, a time limit and retries live. Not for the video."""
import time
from dataclasses import dataclass

from dagflows.authoring import Execution, Retry, RetryCategory, Workflow
from dagflows.failure import EXECUTION, Fail
from dagflows.runtime import Ctx, Result

wf = Workflow("node-rehearsal")

GROUPS = {
    "machines": ["on_default", "on_gp2", "on_gp4", "on_gp8"],
    "retry": ["fails_twice"],
    "timeout": ["too_slow"],
    "timeout_retried": ["too_slow_retried"],
    "plain": ["plain_exception"],
}


@dataclass
class Test:
    which: str = "machines"


test = wf.trigger("test", event=Test)


@wf.node(depends=[test])
def pick(t: Test, ctx: Ctx) -> Result:
    ctx.log.info("running group %s", t.which)
    return Result(output={"which": t.which}, next=GROUPS[t.which])


def limits(ctx: Ctx) -> dict:
    l = ctx.limits
    ctx.log.info("memory %d MB, %d milli-cores, timeout %d ms, attempt %d",
                 l.memory_mb, l.milli_cores, l.timeout_ms, ctx.attempt)
    time.sleep(10)
    return {"memory_mb": l.memory_mb, "milli_cores": l.milli_cores}


@wf.node(depends=[pick])
def on_default(picked: dict, ctx: Ctx) -> dict:
    return limits(ctx)


@wf.node(depends=[pick], execution=Execution(machine="gp-2"))
def on_gp2(picked: dict, ctx: Ctx) -> dict:
    return limits(ctx)


@wf.node(depends=[pick], execution=Execution(machine="gp-4"))
def on_gp4(picked: dict, ctx: Ctx) -> dict:
    return limits(ctx)


@wf.node(depends=[pick], execution=Execution(machine="gp-8"))
def on_gp8(picked: dict, ctx: Ctx) -> dict:
    return limits(ctx)


@wf.node(depends=[pick], execution=Execution(timeout_secs=5), retry=Retry(max_attempts=1))
def too_slow(picked: dict, ctx: Ctx) -> dict:
    ctx.log.info("waiting 20 s with a 5 s limit")
    time.sleep(20)
    return {"done": True}


@wf.node(
    depends=[pick],
    execution=Execution(timeout_secs=5),
    retry=Retry(max_attempts=2, initial_backoff_ms=2_000, retry_on=[RetryCategory.TIMEOUT]),
)
def too_slow_retried(picked: dict, ctx: Ctx) -> dict:
    ctx.log.info("attempt %d", ctx.attempt)
    time.sleep(20)
    return {"done": True}


@wf.node(depends=[pick], retry=Retry(max_attempts=3, initial_backoff_ms=2_000, max_backoff_ms=10_000))
def fails_twice(picked: dict, ctx: Ctx) -> dict:
    ctx.log.info("attempt %d", ctx.attempt)
    if ctx.attempt < 2:
        raise Fail("job list did not answer", category=EXECUTION)
    return {"ok_on_attempt": ctx.attempt}


@wf.node(depends=[pick], retry=Retry(max_attempts=3))
def plain_exception(picked: dict, ctx: Ctx) -> dict:
    ctx.log.info("attempt %d", ctx.attempt)
    raise TimeoutError("the read operation timed out")
