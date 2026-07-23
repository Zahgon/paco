# -*- coding: utf-8 -*-
import asyncio
from collections import deque, namedtuple
from .observer import Observer
from .assertions import isiter

Task = namedtuple('Task', ['index', 'coro'])


@asyncio.coroutine
def safe_run(coro, return_exceptions=False):
    """
    Executes a given coroutine and optionally catches exceptions, returning
    them as value. This function is intended to be used internally.
    """
    try:
        result = yield from coro
    except Exception as err:
        if return_exceptions:
            result = err
        else:
            raise err
    return result


@asyncio.coroutine
def collect(coro, index, results,
            preserve_order=False,
            return_exceptions=False):
    """
    Collect is used internally to execute coroutines and collect the returned
    value. This function is intended to be used internally.
    """
    result = yield from safe_run(coro, return_exceptions=return_exceptions)

    if preserve_order:
        results[index] = result
    else:
        results.append(result)


class ConcurrentExecutor(object):

    def __init__(self, limit=10, loop=None, coros=None, ignore_empty=False):
        self.errors = []
        self.running = False
        self.return_exceptions = False
        self.limit = max(int(limit), 0)
        self.pool = deque()
        self.observer = Observer()
        self.ignore_empty = ignore_empty
        self.loop = loop or asyncio.get_event_loop()
        self.semaphore = asyncio.Semaphore(self.limit, loop=self.loop)

        if isiter(coros):
            self.extend(*coros)

    def __len__(self):
        """
        Returns the current length of the coroutines pool queue.

        Returns:
            int: current coroutines pool length.
        """
        return len(self.pool)

    def reset(self):
        """
        Resets the executer scheduler internal state.

        Raises:
            RuntimeError: is the executor is still running.
        """
        if self.running:
            raise RuntimeError('paco: executor is still running')

        self.pool.clear()
        self.observer.clear()
        self.semaphore = asyncio.Semaphore(self.limit, loop=self.loop)

    def cancel(self):
        """
        Tries to gracefully cancel the pending coroutine scheduled
        coroutine tasks.
        """
        self.pool.clear()
        self.running = False

    def on(self, event, fn):
        pass

    def off(self, event):
        pass

    def extend(self, *coros):
        pass

    def add(self, coro, *args, **kw):
        """
        Adds a new coroutine function with optional variadic argumetns.

        Arguments:
            coro (coroutine function): coroutine to execute.
            *args (mixed): optional variadic arguments

        Raises:
            TypeError: if the coro object is not a valid coroutine

        Returns:
            future: coroutine wrapped future
        """
        if asyncio.iscoroutinefunction(coro):
            coro = coro(*args, **kw)

        if not asyncio.iscoroutine(coro):
            raise TypeError('paco: coro must be a coroutine object')

        index = max(len(self.pool), 0)
        task = Task(index, coro)

        self.pool.append(task)

        return coro

    submit = add

    @asyncio.coroutine
    def _run_sequentially(self):
        done, pending = [], []

        while len(self.pool):
            future = asyncio.Future(loop=self.loop)
            pending.append(future)

            result = yield from self._run_coro((self.pool.popleft()))

            if isinstance(result, Exception):
                if not self.return_exceptions:
                    raise result
                future.set_exception(result)
            else:
                future.set_result(result)

            done.append(pending.pop())

        return set(done), set(pending)

    @asyncio.coroutine
    def _run_concurrently(self, timeout=None, return_when='ALL_COMPLETED'):
        coros = []
        limit = self.limit

        while len(self.pool):
            task = self.pool.popleft()

            if limit <= 0:
                coros.append(self._run_coro(task))
            else:
                coros.append(self._schedule_coro(task))

        return (yield from asyncio.wait(coros,
                                        loop=self.loop,
                                        timeout=timeout,
                                        return_when=return_when))

    @asyncio.coroutine
    def _run_coro(self, task):
        if not self.running:
            return None

        yield from self.observer.trigger('task.start', task)

        index, coro = task

        try:
            result = yield from safe_run(
                coro, return_exceptions=self.return_exceptions)
        except Exception as err:
            self.errors.append(err)
            yield from self.observer.trigger('task.error', task, err)
            raise err  # important: re-raise exception for asyncio propagation

        yield from self.observer.trigger('task.finish', task, result)

        return result

    @asyncio.coroutine
    def _schedule_coro(self, task):
        """
        Executes a given coroutine in the next available slot.

        Slots are available based on a simple free slots
        scheduling semaphore-based algorithm.
        """
        with (yield from self.semaphore):
            return (yield from self._run_coro(task))

    @asyncio.coroutine
    def run(self,
            timeout=None,
            return_when=None,
            return_exceptions=None,
            ignore_empty=None):
        """
        Executes the registered coroutines in the executor queue.

        Arguments:
            timeout (int/float): max execution timeout. No limit by default.
            return_exceptions (bool): in case of coroutine exception.
            return_when (str): sets when coroutine should be resolved.
                See `asyncio.wait`_ for supported values.
            ignore_empty (bool, optional): do not raise an exception if there are
                no coroutines to schedule are empty.

        Returns:
            asyncio.Future (tuple): two sets of Futures: ``(done, pending)``

        Raises:
            ValueError: if there is no coroutines to schedule.
            RuntimeError: if executor is still running.
            TimeoutError: if execution takes more than expected.

        .. _asyncio.wait: https://docs.python.org/3/library/asyncio-task.html#asyncio.wait  # noqa
        """
        if self.running:
            raise RuntimeError('paco: executor is already running')

        ignore_empty = (self.ignore_empty if ignore_empty is None
                        else ignore_empty)

        if len(self.pool) == 0:
            if ignore_empty:
                return (tuple(), tuple())
            raise ValueError('paco: pool of coroutines is empty')

        self.running = True

        if return_exceptions is not None:
            self.return_exceptions = return_exceptions

        if return_exceptions is False and return_when is None:
            return_when = 'FIRST_EXCEPTION'

        if return_when is None:
            return_when = 'ALL_COMPLETED'

        yield from self.observer.trigger('start', self)

        if self.limit == 1:
            done, pending = yield from self._run_sequentially()

        if self.limit != 1:
            done, pending = yield from self._run_concurrently(
                timeout=timeout,
                return_when=return_when)

        self.running = False

        if self.return_exceptions is False and self.errors:
            err = self.errors[0]
            err.errors = self.errors[1:]
            raise err

        yield from self.observer.trigger('finish', self)

        self.reset()

        return done, pending

    wait = run

    def is_running(self):
        pass


concurrent = ConcurrentExecutor
