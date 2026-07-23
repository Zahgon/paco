# -*- coding: utf-8 -*-
import asyncio
from inspect import isfunction


def coroutine_wrapper(fn):
    pass


class Observer(object):

    def __init__(self):
        self._pool = {}

    def observe(self, event, fn):
        pass

    def remove(self, event=None):
        pass

    def clear(self):
        """
        Clear all the registered observers.
        """
        self._pool = {}

    on = observe
    off = remove

    @asyncio.coroutine
    def trigger(self, event, *args, **kw):
        """
        Triggers event observers for the given event name,
        passing custom variadic arguments.
        """
        observers = self._pool.get(event)

        if not observers or len(observers) == 0:
            return None

        for fn in observers:
            yield from fn(*args, **kw)
