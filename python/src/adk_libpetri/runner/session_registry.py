"""Lazy ``SessionKey -> PetriRunner`` map: one net per user (commitment 8).

Two ownership modes:

* :meth:`SessionExecutorRegistry.strong_owned` (**the default**). Entries live
  until :meth:`close` / :meth:`close_all` from your session-end hook. A
  forgotten close is a *visible* leak: :meth:`size` grows.
* :meth:`SessionExecutorRegistry.finalizer_owned` (opt-in; Java
  ``cleanerOwned``). Each runner is bound to a caller-supplied *lifetime
  owner* through ``weakref.finalize``; when the owner is collected the runner
  is torn down. Its wrong-owner failure is invisible (silent teardown), so
  use it only with an owner whose collection genuinely tracks session end:
  a websocket connection held until disconnect, or a value from your own
  per-session map. **Not** ADK's ``Session`` under ``InMemorySessionService``,
  which hands out deep copies.

**Idle sessions.** ADK has no session-end hook. With ``idle_timeout`` a
sweeper closes a runner no turn has used for that long, once it rests at the
marking it started from (:meth:`SessionExecutorRegistry.evict_idle`); the
session's next turn starts a fresh one. Adapters hold the runner for a turn
with :meth:`SessionExecutorRegistry.using`, so a runner in use is never idle.
The registry a ``PetriWorkflow`` or ``PetriNet`` node makes for itself closes
idle sessions after :data:`NODE_IDLE_TIMEOUT`.

Owner identity (``is``) is load-bearing in both modes: it de-duplicates
concurrent first calls, and a different owner for a known key raises.

**Checkpointing** (``@experimental``). With a :class:`SessionCheckpointStore`
the registry saves a session's final marking at teardown. Teardown drains
first; until the save is done the key stays taken, so a replacement runner
resumes from what the old one left and a key never has two serving runners.
A run that does not drain quiescent within the timeout has its checkpoint
removed rather than left stale. :meth:`discard` ends a session unsaved.
"""

from __future__ import annotations

import asyncio
import concurrent.futures as cf
import contextlib
import inspect
import logging
import threading
import time
import weakref
from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import timedelta
from typing import Any, Literal

from .._experimental import experimental
from .checkpoint_store import Checkpoint, SessionCheckpointStore
from .petri_runner import DEFAULT_CLOSE_TIMEOUT, TURN_END_REFUSED, PetriRunner
from .session_key import SessionKey

UNRESTORABLE = "adk_libpetri.registry.unrestorable"
"""A runner attachment: ``Callable[[Checkpoint], str | None]``, why a run at this
marking could not be resumed from a checkpoint (state kept outside the net), or
``None``. Such a run is never evicted for idleness, and a close does not save it."""


def _unrestorable(runner: PetriRunner, marking: Checkpoint) -> str | None:
    refused = runner.attachments.get(TURN_END_REFUSED)
    if refused is not None:
        return f"it closed before its net heard {refused!r}, so a turn of it never ended"
    why: Callable[[Checkpoint], str | None] | None = runner.attachments.get(UNRESTORABLE)
    return why(marking) if why is not None else None


log = logging.getLogger("adk_libpetri.registry")

DEFAULT_CHECKPOINT_TIMEOUT = timedelta(seconds=30)

NODE_IDLE_TIMEOUT = timedelta(minutes=15)
"""The ``idle_timeout`` of the registry a node makes for itself."""

Factory = Callable[[SessionKey], "PetriRunner | Awaitable[PetriRunner]"]


class _NoOwner:
    def __repr__(self) -> str:
        return "<no owner>"


NO_OWNER: Any = _NoOwner()


class _Live:
    __slots__ = ("__weakref__", "last_used", "leases", "owner_ref", "runner")

    def __init__(self, runner: PetriRunner, owner_ref: Callable[[], Any], now: float) -> None:
        self.runner = runner
        self.owner_ref = owner_ref
        self.leases = 0  # turns (or live sessions) using it now: never idle while > 0
        self.last_used = now


class _Closing:
    __slots__ = ("done",)

    def __init__(self) -> None:
        self.done: cf.Future[None] = cf.Future()
        # Running from the start: a waiter's cancel (asyncio.wrap_future passes
        # it on) must not cancel the teardown every other waiter waits for.
        self.done.set_running_or_notify_cancel()


def _close_in_background(runner: PetriRunner) -> None:
    """Drain and end a run nobody waits for, off the calling thread: a run that
    never drains (a pending timer) is killed past the close bound."""
    threading.Thread(target=runner.close, name="petri-runner-close", daemon=True).start()


class SessionExecutorRegistry:
    def __init__(
        self,
        mode: Literal["strong", "finalizer"],
        checkpoints: SessionCheckpointStore | None = None,
        checkpoint_timeout: timedelta = DEFAULT_CHECKPOINT_TIMEOUT,
        idle_timeout: timedelta | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._mode = mode
        self._checkpoints = checkpoints
        self._timeout = checkpoint_timeout
        self._idle = idle_timeout.total_seconds() if idle_timeout is not None else None
        self._clock = clock
        self._slots: dict[SessionKey, _Live | _Closing] = {}
        self._lock = threading.RLock()
        self._sweeper: threading.Thread | None = None
        self._kept: set[SessionKey] = set()  # warned once: idle, but its marking holds state

    @classmethod
    def strong_owned(
        cls,
        checkpoints: SessionCheckpointStore | None = None,
        checkpoint_timeout: timedelta = DEFAULT_CHECKPOINT_TIMEOUT,
        idle_timeout: timedelta | None = None,
    ) -> SessionExecutorRegistry:
        """Entries live until ``close``, or with ``idle_timeout`` until idle."""
        return cls("strong", checkpoints, checkpoint_timeout, idle_timeout)

    @classmethod
    def finalizer_owned(
        cls,
        checkpoints: SessionCheckpointStore | None = None,
        checkpoint_timeout: timedelta = DEFAULT_CHECKPOINT_TIMEOUT,
        idle_timeout: timedelta | None = None,
    ) -> SessionExecutorRegistry:
        return cls("finalizer", checkpoints, checkpoint_timeout, idle_timeout)

    @property
    def is_finalizer_owned(self) -> bool:
        return self._mode == "finalizer"

    @property
    def checkpoints(self) -> SessionCheckpointStore | None:
        """The store this registry checkpoints a session's net into, if any.

        A factory resumes from it (``Builder.resume_from``), so a session whose
        idle net was checkpointed and closed carries on where it was.
        """
        return self._checkpoints

    # -- lookup ------------------------------------------------------------

    def get(self, key: SessionKey) -> PetriRunner | None:
        """The serving runner, or ``None`` (one being torn down is not serving).

        Counts as a use: an idle sweep that has not closed the runner yet leaves
        it open, so a signal injected through it never lands in a net being
        closed."""
        with self._lock:
            slot = self._slots.get(key)
            if not isinstance(slot, _Live):
                return None
            slot.last_used = self._clock()
            return slot.runner

    def size(self) -> int:
        with self._lock:
            return sum(isinstance(s, _Live) for s in self._slots.values())

    def __len__(self) -> int:
        return self.size()

    def get_or_create(
        self, key: SessionKey, factory: Factory, owner: Any = NO_OWNER
    ) -> PetriRunner:
        """The runner for ``key``, created by ``factory`` on first call (sync).

        Waits for a teardown of ``key`` in progress, so a resuming factory
        reads what the previous runner saved. ``factory`` must be sync here.
        """
        owner = self._check_owner(owner)
        while True:
            reused, closing = self._lookup(key, owner)
            if reused is not None:
                return reused
            if closing is not None:
                closing.done.result()
                continue
            created = factory(key)
            if inspect.isawaitable(created):
                raise TypeError("an async factory needs aget_or_create")
            won = self._install(key, owner, created)
            if won is not None:
                return won

    async def aget_or_create(
        self, key: SessionKey, factory: Factory, owner: Any = NO_OWNER
    ) -> PetriRunner:
        """:meth:`get_or_create` for async callers; ``factory`` may be ``async``."""
        owner = self._check_owner(owner)
        while True:
            reused, closing = self._lookup(key, owner)
            if reused is not None:
                return reused
            if closing is not None:
                await asyncio.shield(asyncio.wrap_future(closing.done))
                continue
            created = factory(key)
            if inspect.isawaitable(created):
                created = await created
            won = self._install(key, owner, created)
            if won is not None:
                return won

    @contextlib.asynccontextmanager
    async def using(
        self, key: SessionKey, factory: Factory, owner: Any = NO_OWNER
    ) -> AsyncGenerator[PetriRunner]:
        """:meth:`aget_or_create`, holding the runner for the body: a runner in
        use is never closed as idle (``async with registry.using(...) as r``)."""
        while True:
            runner = await self.aget_or_create(key, factory, owner)
            with self._lock:
                live = self._slots.get(key)
                if isinstance(live, _Live) and live.runner is runner:
                    live.leases += 1
                    break
            # closed between the lookup and the lease: take the next one
        try:
            yield runner
        finally:
            with self._lock:
                live.leases -= 1
                live.last_used = self._clock()

    # -- idle sessions -------------------------------------------------------

    def evict_idle(self) -> int:
        """Close each runner idle past ``idle_timeout``; returns how many closed.

        ADK has no session-end hook, so a server would otherwise keep a net (and
        its executor) for every session it ever served. A runner is idle when no
        :meth:`using` body holds it and it has not been looked up for
        ``idle_timeout``. It is closed when no action is in flight and its
        marking is the one it started from, so a fresh runner from the factory
        serves the session's next turn the same. A runner whose marking holds
        session state is checkpointed first when the registry has a checkpoint
        store; without one it is kept, with one warning. Blocks the calling
        thread (snapshots, drains): call it off the orchestrator loop. A sweeper
        thread calls it while the registry has runners and an ``idle_timeout``.
        """
        if self._idle is None:
            return 0
        now = self._clock()
        with self._lock:
            due = [
                (k, s, s.last_used)
                for k, s in self._slots.items()
                if isinstance(s, _Live) and s.leases == 0 and now - s.last_used >= self._idle
            ]
        return sum(self._evict_idle(k, live, seen) for k, live, seen in due)

    async def aevict_idle(self) -> int:
        return await asyncio.to_thread(self.evict_idle)

    def _evict_idle(self, key: SessionKey, live: _Live, seen: float) -> bool:
        as_started = live.runner.rests_as_started()
        if not as_started and self._checkpoints is None:
            if key not in self._kept:
                self._kept.add(key)
                log.warning(
                    "Session %s is idle, but its net holds state its factory would not "
                    "recreate (or is still busy), so it stays open. Close it from your "
                    "session-end hook, or give the registry a checkpoint store.",
                    key,
                )
            return False
        rest: Checkpoint | None = None
        if not as_started:
            # Saved as it rests now: a pending timer never lets the run drain
            # to quiescence, and a restore restarts timers.
            rest = live.runner.rest_marking()
            if rest is None:
                return False  # an action is in flight: not idle yet
            why = _unrestorable(live.runner, rest)
            if why is not None:
                if key not in self._kept:
                    self._kept.add(key)
                    log.warning("Session %s is idle but stays open: %s.", key, why)
                return False
        closing = _Closing()
        with self._lock:
            if self._slots.get(key) is not live or live.leases or live.last_used != seen:
                return False  # used again meanwhile
            self._slots[key] = closing
        return self._end_at_rest(key, live, closing, rest)

    def _end_at_rest(
        self, key: SessionKey, live: _Live, closing: _Closing, marking: Checkpoint | None
    ) -> bool:
        """End an idle run: save ``marking`` (``None``: the factory rebuilds the
        session), then kill the run. It is not drained, which a pending timer
        would never let finish; a timer due meanwhile fires again after a resume.
        A failed save keeps the run serving; it is tried again once the run has
        been idle another ``idle_timeout``."""
        kept = False
        try:
            if marking is not None and not self._save(key, marking):
                kept = True
                return False
            return True
        finally:
            if not kept:  # whatever the save raised: a run whose slot goes ends
                live.runner.kill()
                live.runner.await_termination(5.0)
            with self._lock:
                if self._slots.get(key) is closing:
                    if kept:
                        # Tried again an idle_timeout from now, not every sweep.
                        live.last_used = self._clock()
                        self._slots[key] = live
                        self._start_sweeper()  # a sweeper may have quit meanwhile
                    else:
                        del self._slots[key]
                if not kept:
                    self._kept.discard(key)
            closing.done.set_result(None)

    def _start_sweeper(self) -> None:
        """Under the lock: one daemon thread per registry, while it has runners."""
        if self._idle is None or self._sweeper is not None:
            return
        self._sweeper = threading.Thread(
            target=self._sweep, name="petri-session-sweeper", daemon=True
        )
        self._sweeper.start()

    def _sweep(self) -> None:
        assert self._idle is not None
        period = max(1.0, self._idle / 4)
        try:
            while True:
                time.sleep(period)
                with self._lock:
                    if not any(isinstance(s, _Live) for s in self._slots.values()):
                        # Decided and cleared at once: a runner installed after
                        # this starts its own sweeper.
                        self._sweeper = None
                        return
                try:
                    self.evict_idle()
                except (Exception, asyncio.CancelledError):
                    # A runner whose orchestrator closed under it ends with a
                    # CancelledError; the other sessions still get swept.
                    log.exception("Evicting idle sessions failed")
        finally:
            # However it ends, the next runner installed starts a new sweeper.
            with self._lock:
                if self._sweeper is threading.current_thread():
                    self._sweeper = None

    def _check_owner(self, owner: Any) -> Any:
        if owner is None:
            raise ValueError("owner must not be None")
        if owner is NO_OWNER and self._mode == "finalizer":
            raise ValueError(
                "A finalizer_owned() registry needs a lifetime owner: its runner is torn "
                "down when the owner is collected. Pass one, or use strong_owned() and "
                "close(key) from your session-end hook."
            )
        if self._mode == "finalizer":
            # Checked before the factory runs: failing in _install would orphan
            # a started runner that no slot, and so no teardown, ever reaches.
            try:
                weakref.ref(owner)
            except TypeError:
                raise TypeError(
                    f"A finalizer_owned() owner must be weakly referenceable; "
                    f"{type(owner).__name__} is not (object(), str, int and tuple are not). "
                    "Use the session's own object (a websocket connection, a holder instance)."
                ) from None
        return owner

    def _lookup(self, key: SessionKey, owner: Any) -> tuple[PetriRunner | None, _Closing | None]:
        with self._lock:
            slot = self._slots.get(key)
            if isinstance(slot, _Closing):
                return None, slot
            if slot is None:
                return None, None
            original = slot.owner_ref()
            if original is owner:
                slot.last_used = self._clock()
                return slot.runner, None
            if original is not None:
                self._owner_mismatch(key, original, owner)
            stale = slot  # owner collected: stale entry
        self._evict(key, stale)
        return None, None

    @staticmethod
    def _owner_mismatch(key: SessionKey, original: Any, candidate: Any) -> None:
        if original is NO_OWNER or candidate is NO_OWNER:
            first = "without an owner" if original is NO_OWNER else "with an owner"
            now = "without one" if candidate is NO_OWNER else "with one"
            raise RuntimeError(
                f"SessionKey {key} was first requested {first} and is now requested {now}. "
                "Use one form per key: ownerless everywhere, or the same owner everywhere. "
                "A PetriAgent built without an owner_extractor uses the ownerless form."
            )
        raise RuntimeError(
            f"SessionKey {key} is already bound to a different lifetime owner. One owner per "
            "key, ever. Hold a stable identity for the session (a websocket connection, a "
            "value from your own per-session map). ctx.session is NOT stable under "
            "InMemorySessionService, which returns copies."
        )

    def _install(self, key: SessionKey, owner: Any, created: PetriRunner) -> PetriRunner | None:
        with self._lock:
            winner = self._slots.get(key)
            if winner is None:
                now = self._clock()
                if self._mode == "finalizer":
                    live = _Live(created, weakref.ref(owner), now)
                    slot_ref = weakref.ref(live)
                    weakref.finalize(owner, self._on_owner_collected, key, slot_ref)
                else:
                    live = _Live(created, lambda o=owner: o, now)
                self._slots[key] = live
                self._kept.discard(key)
                self._start_sweeper()
                return created
        created.kill()  # lost a creation race: it never served, and holds nothing
        if isinstance(winner, _Live):
            reused, _ = self._lookup(key, owner)
            return reused
        return None

    # -- teardown ----------------------------------------------------------

    def _on_owner_collected(self, key: SessionKey, slot_ref: weakref.ref[_Live]) -> None:
        """Finalizer callback: may run on any thread, mid-GC. Never blocks."""
        live = slot_ref()
        if live is None:
            return
        closing = _Closing()
        if not self._replace(key, live, closing):
            return
        if self._checkpoints is None:
            self._settle(key, live.runner, closing, save=True)
            _close_in_background(live.runner)
            return
        threading.Thread(
            target=self._settle,
            args=(key, live.runner, closing, True),
            name=f"petri-checkpoint-{key.session_id}",
            daemon=True,
        ).start()

    def _replace(self, key: SessionKey, old: _Live, new: _Closing) -> bool:
        with self._lock:
            if self._slots.get(key) is old:
                self._slots[key] = new
                return True
            return False

    def close(self, key: SessionKey) -> bool:
        """Tear ``key``'s runner down (checkpointing it, if configured) and wait.

        ``True`` if this call tore a runner down.
        """
        return self._end(key, save=True)

    @experimental
    def discard(self, key: SessionKey) -> bool:
        """End a session for good: no save, and its stored checkpoint is removed."""
        return self._end(key, save=False)

    def _kill_all(self) -> None:
        """For a registry without a checkpoint store: kill every serving run at
        once (in-flight work abandoned) and forget it, waiting at most a second
        for each, since a blocked synchronous action does not end on a kill."""
        assert self._checkpoints is None
        with self._lock:
            keys = [k for k, s in self._slots.items() if isinstance(s, _Live)]
            runners = [s.runner for s in self._slots.values() if isinstance(s, _Live)]
        for runner in runners:
            with contextlib.suppress(Exception):
                runner.kill()
        for key in keys:
            self._end(key, save=True, close_timeout=timedelta(seconds=1))

    def close_all(self) -> None:
        with self._lock:
            keys = list(self._slots)
        for k in keys:
            self.close(k)

    async def aclose(self, key: SessionKey) -> bool:
        return await asyncio.to_thread(self.close, key)

    async def aclose_all(self) -> None:
        await asyncio.to_thread(self.close_all)

    def __enter__(self) -> SessionExecutorRegistry:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close_all()

    def _end(
        self,
        key: SessionKey,
        save: bool,
        close_timeout: timedelta = DEFAULT_CLOSE_TIMEOUT,
    ) -> bool:
        while True:
            closing = _Closing()
            with self._lock:
                slot = self._slots.get(key)
                if isinstance(slot, _Live):
                    self._slots[key] = closing
            if slot is None:
                if not save:
                    self._remove_checkpoint(key)
                return False
            if isinstance(slot, _Closing):
                slot.done.result()
                continue  # gone, or put back serving by an idle sweep whose save failed
            try:
                self._settle(key, slot.runner, closing, save)
            finally:
                slot.runner.close(close_timeout)  # bounded: a run that never drains is killed
            return True

    def _evict(self, key: SessionKey, stale: _Live) -> None:
        closing = _Closing()
        if not self._replace(key, stale, closing):
            return
        try:
            self._settle(key, stale.runner, closing, save=True)
        finally:
            _close_in_background(stale.runner)

    def _settle(self, key: SessionKey, runner: PetriRunner, closing: _Closing, save: bool) -> None:
        try:
            # Taken before the drain, which answers no snapshot: if the run never
            # drains (a pending timer), the marking it rested at is saved. Input
            # is refused first, so none goes in after the marking is taken.
            rest = None
            if save and self._checkpoints is not None:
                runner._close_ingress()  # pyright: ignore[reportPrivateUsage]
                rest = runner.rest_marking()
            runner.drain()
            if self._checkpoints is not None:
                if save:
                    self._save_final_marking(key, runner, rest)
                else:
                    self._remove_checkpoint(key)
        finally:
            with self._lock:
                if self._slots.get(key) is closing:
                    del self._slots[key]
                self._kept.discard(key)
            closing.done.set_result(None)

    def _save_final_marking(
        self, key: SessionKey, runner: PetriRunner, rest: Checkpoint | None
    ) -> None:
        assert self._checkpoints is not None
        if not runner.await_termination(self._timeout):
            # Still running: a pending timer never lets a run drain. It is ended
            # here, before the session is free for a new runner to resume it.
            runner.kill()
            runner.await_termination(1.0)
            if rest is not None:
                # The marking it rested at before the drain is the session's
                # state (a timer due since fires again after the resume).
                self._save_restorable(key, runner, rest)
                return
            log.warning(
                "Session %s did not drain within %s; not checkpointed, and its earlier "
                "checkpoint is removed.",
                key,
                self._timeout,
            )
            self._remove_checkpoint(key)
            return
        try:
            marking = runner.checkpoint_marking()
        except Exception:
            log.warning(
                "Session %s cannot be checkpointed; its earlier checkpoint is removed.",
                key,
                exc_info=True,
            )
            self._remove_checkpoint(key)
            return
        if marking is None:
            reason = runner.termination_reason
            level = logging.DEBUG if reason == "terminal" else logging.WARNING
            log.log(
                level,
                "Session %s ended %s, not quiescent after its drain, so there is no marking "
                "to resume from; its earlier checkpoint is removed.",
                key,
                reason,
            )
            self._remove_checkpoint(key)
            return
        self._save_restorable(key, runner, marking)

    def _save_restorable(self, key: SessionKey, runner: PetriRunner, marking: Checkpoint) -> None:
        why = _unrestorable(runner, marking)
        if why is not None:
            log.warning(
                "Session %s is not checkpointed (%s); its earlier checkpoint is removed.",
                key,
                why,
            )
            self._remove_checkpoint(key)
            return
        self._save(key, marking)

    def _save(self, key: SessionKey, marking: Checkpoint) -> bool:
        """``True`` if saved; on failure the earlier checkpoint is removed."""
        assert self._checkpoints is not None
        try:
            self._checkpoints.save(key, marking)
            return True
        except Exception:
            log.warning(
                "Checkpointing session %s failed; its earlier checkpoint is removed.",
                key,
                exc_info=True,
            )
            self._remove_checkpoint(key)
            return False
        except BaseException:
            # Not swallowed, but the checkpoint it could not replace must not
            # outlive it as this session's last word (Java: catch Error).
            self._remove_checkpoint(key)
            raise

    def _remove_checkpoint(self, key: SessionKey) -> None:
        if self._checkpoints is None:
            return
        try:
            self._checkpoints.remove(key)
        except Exception:
            log.warning(
                "Removing the checkpoint of session %s failed; a later resume may "
                "restore an older marking.",
                key,
                exc_info=True,
            )
