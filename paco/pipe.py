# -*- coding: utf-8 -*-
import asyncio
import functools
from inspect import isfunction, getargspec
from .generator import consume
from .assertions import isiter

IterableError = TypeError('pipeline yielded a non iterable object')


class PipeOverloader(object):
    def __init__(self, fn, args, kw):
        self.__fn = fn
        self.__args = args
        self.__kw = kw

    @asyncio.coroutine
    def __await_coro(self, coro):
        pass

    @asyncio.coroutine
    def __consume_generator(self, iterable):
        pass

    def __trigger(self, iterable):
        pass

    def __ror__(self, iterable):
        """
        Overloads ``|`` operator expressions.
        """
        if not iterable:
            raise IterableError

        if hasattr(iterable, '__anext__'):
            return self.__consume_generator(iterable)

        if asyncio.iscoroutine(iterable):
            return self.__await_coro(iterable)

        return self.__trigger(iterable)

    def __call__(self, *args, **kw):
        """
        Maintain callable object behaviour.
        """
        _args = self.__args + args
        _kw = self.__kw
        _kw.update(kw)

        self.__args = None
        self.__kw = None

        return self.__fn(*_args, **_kw)


def overload(fn):
    pass
