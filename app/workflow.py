"""Rehearsal only: checks machines, a time limit and retries live. Not for the video."""
import time

from dagflows.authoring import Execution, Retry, RetryCategory, Workflow
from dagflows.failure import EXECUTION, Fail
from dagflows.runtime import Ctx

wf = Workflow("node-rehearsal")


def limits(ctx: Ctx) -> dict:
    l = ctx.limits
    ctx.log.info("memory %d MB, %d milli-cores, timeout %d ms, attempt %d",
                 l.memory_mb, l.milli_cores, l.timeout_ms, ctx.attempt)
    time.sleep(10)
    return {"memory_mb": l.memory_mb, "milli_cores": l.milli_cores}


@wf.node()
def on_default(ctx: Ctx) -> dict:
    return limits(ctx)


@wf.node(execution=Execution(machine="gp-2"))
def on_gp2(ctx: Ctx) -> dict:
    return limits(ctx)


@wf.node(execution=Execution(machine="gp-4"))
def on_gp4(ctx: Ctx) -> dict:
    return limits(ctx)


@wf.node(execution=Execution(machine="gp-8"))
def on_gp8(ctx: Ctx) -> dict:
    return limits(ctx)


@wf.node(execution=Execution(timeout_secs=5), retry=Retry(max_attempts=1))
def too_slow(ctx: Ctx) -> dict:
    ctx.log.info("waiting 20 s with a 5 s limit")
    time.sleep(20)
    return {"done": True}


@wf.node(
    execution=Execution(timeout_secs=5),
    retry=Retry(max_attempts=2, initial_backoff_ms=2_000, retry_on=[RetryCategory.TIMEOUT]),
)
def too_slow_retried(ctx: Ctx) -> dict:
    ctx.log.info("attempt %d", ctx.attempt)
    time.sleep(20)
    return {"done": True}


@wf.node(retry=Retry(max_attempts=3, initial_backoff_ms=2_000, max_backoff_ms=10_000))
def fails_twice(ctx: Ctx) -> dict:
    ctx.log.info("attempt %d", ctx.attempt)
    if ctx.attempt < 2:
        raise Fail("job list did not answer", category=EXECUTION)
    return {"ok_on_attempt": ctx.attempt}


@wf.node(retry=Retry(max_attempts=3))
def plain_exception(ctx: Ctx) -> dict:
    ctx.log.info("attempt %d", ctx.attempt)
    raise TimeoutError("the read operation timed out")
