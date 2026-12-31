import unittest
import asyncio

from dz2_starter import (
    fetch_source,
    aggregate_sequential,
    aggregate_with_tasks,
    aggregate_with_partial_results,
    cancellation_demo
)

class Test(unittest.IsolatedAsyncioTestCase):
    async def test_fetch_source_success(self):
        """Успешный вызов возвращает строку с ожидаемым содержимым"""
        result = await fetch_source("profile", 0.01)
        self.assertEqual(result, "Profile data")

    async def test_aggregate_sequential_collects_all(self):
        """Все источники попадают в результат под своими именами"""
        sources = (("a", 0.01), ("b", 0.01))
        result = await aggregate_sequential(sources)
        self.assertEqual(result, {"a": "A data", "b": "B data"})

    async def test_aggregate_with_tasks_is_concurrent(self):
        """Конкурентный запуск быстрее суммы задержек"""
        sources = (("a", 0.05), ("b", 0.05), ("c", 0.05))
        loop = asyncio.get_running_loop()
        start = loop.time()
        result = await aggregate_with_tasks(sources)
        elapsed = loop.time() - start

        self.assertEqual(set(result), {"a", "b", "c"})
        self.assertLess(elapsed, 0.15, f"Похоже на последовательный запуск: {elapsed:.3f}s")

    async def test_partial_results_keep_successes_when_one_fails(self):
        """Ошибка одного источника не теряет успешные ответы остальных"""
        sources = (("ok", 0.01), ("bad", 0.01))
        result = await aggregate_with_partial_results(sources, failing_sources={"bad"})

        self.assertEqual(result["ok"], "Ok data")
        self.assertIsInstance(result["bad"], RuntimeError)

    async def test_cancellation_demo_returns_true(self):
        """Функция возвращает True, только если задача реально отменена"""
        cancelled = await cancellation_demo()
        self.assertTrue(cancelled)