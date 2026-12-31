"""ДЗ2. Надёжный асинхронный агрегатор данных.

Запуск: python dz2_starter.py
Только стандартная библиотека Python.

Базовая часть (последовательный и конкурентный запуск) уже подготовлена
по материалам семинара 4. Основная работа — части B и C.
"""

from __future__ import annotations

import asyncio

DEFAULT_SOURCES: tuple[tuple[str, float], ...] = (
    ("profile", 1.0),
    ("orders", 1.5),
    ("recommendations", 1.0),
)


async def fetch_source(
    name: str,
    delay: float,
    *,
    should_fail: bool = False,
) -> str:
    """Имитирует асинхронный запрос к источнику данных."""
    print(f"[{name}] start")
    try:
        await asyncio.sleep(delay)
    except asyncio.CancelledError:
        # TODO (часть C): выведите сообщение об отмене.
        # Важно: после дополнительной обработки обязательно выполните raise.
        print(f"[{name}] cancelled")
        raise

    if should_fail:
        raise RuntimeError(f"Source {name!r} failed")

    print(f"[{name}] done")
    return f"{name.title()} data"


# Базовый код из семинара 4. Его не нужно переписывать.
async def aggregate_sequential(
    sources: tuple[tuple[str, float], ...] = DEFAULT_SOURCES,
) -> dict[str, str]:
    result: dict[str, str] = {}
    for name, delay in sources:
        result[name] = await fetch_source(name, delay)
    return result


async def aggregate_with_tasks(
    sources: tuple[tuple[str, float], ...] = DEFAULT_SOURCES,
) -> dict[str, str]:
    tasks = [
        asyncio.create_task(fetch_source(name, delay), name=f"fetch:{name}")
        for name, delay in sources
    ]
    results = await asyncio.gather(*tasks)
    return dict(zip((name for name, _ in sources), results, strict=True))


async def aggregate_with_partial_results(
    sources: tuple[tuple[str, float], ...] = DEFAULT_SOURCES,
    failing_sources: set[str] | None = None,
) -> dict[str, str | BaseException]:
    """Вернуть результат каждого источника, включая объект исключения.

    Часть B: реализуйте создание Task и сбор результатов так, чтобы ошибка
    одного источника не приводила к потере успешных ответов остальных.
    По умолчанию должен падать только источник orders.
    """
    if failing_sources is None:
        failing_sources = {"orders"}

    # TODO B1: создайте Task для каждого источника. Передавайте
    # should_fail=(name in failing_sources) в fetch_source().
    # Сохраните имена источников в том же порядке, что и задачи.
    tasks: list[asyncio.Task[str]] = []
    names: list[str] = []
    # TODO: заполните tasks и names циклом по sources.
    for name, delay in sources:
        tasks.append(
            asyncio.create_task(
                fetch_source(name, delay, should_fail=(name in failing_sources))
            )
        )
        names.append(name)

    # TODO B2: соберите задачи через gather(..., return_exceptions=True).
    # Затем верните словарь {имя_источника: результат_или_исключение}.
    ans_dict: dict[str, str | BaseException] = {}
    results = await asyncio.gather(*tasks, return_exceptions=True)
    for name, res in zip((name for name, _ in sources), results):
        ans_dict[name] = res
    return ans_dict


async def cancellation_demo() -> bool:
    """Продемонстрировать явную отмену долгой Task.

    Верните True, если задача действительно завершилась отменой.
    """
    # TODO C1: создайте Task для fetch_source("slow_report", 5.0).
    # TODO C2: подождите короткое время (например, 0.1 секунды), затем cancel().
    # TODO C3: await-ните Task и обработайте asyncio.CancelledError.
    # При подтверждённой отмене выведите сообщение и верните True.
    raise NotImplementedError("Реализуйте часть C")


def print_partial_results(results: dict[str, str | BaseException]) -> None:
    """Напечатать успешные результаты и ошибки в читаемом виде."""
    for name, result in results.items():
        if isinstance(result, BaseException):
            print(f"{name}: ERROR — {type(result).__name__}: {result}")
        else:
            print(f"{name}: {result}")


async def main() -> None:
    print("=== Проверка базового агрегатора из семинара 4 ===")
    result = await aggregate_with_tasks()
    assert set(result) == {"profile", "orders", "recommendations"}
    print("Базовый агрегатор работает.\n")

    print("=== Часть B: частичный результат при ошибке orders ===")
    partial = await aggregate_with_partial_results()
    print_partial_results(partial)
    assert isinstance(partial["orders"], RuntimeError)
    assert partial["profile"] == "Profile data"
    assert partial["recommendations"] == "Recommendations data"
    print("Проверка части B пройдена.\n")

    print("=== Часть C: отмена долгой Task ===")
    cancelled = await cancellation_demo()
    assert cancelled, "Task должна завершиться отменой"
    print("Проверка части C пройдена.")


if __name__ == "__main__":
    asyncio.run(main())
