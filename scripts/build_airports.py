#!/usr/bin/env python3
"""Справочник аэропортов для автокомплита: core/airport_network.json.

Источник — OurAirports (public domain): https://davidmegginson.github.io/ourairports-data/airports.csv
(тот же набор, что датасет HuggingFace ronnieaban/world-airports, из которого раньше собирался
data/airport_network.json скриптом build_airport_network.py). В файл попадают только поля,
которые читает планировщик (`planner/src/airports.rs`, NetworkEntry): name, municipality,
country (ISO2). Список соседних аэропортов не нужен — переезд считается по core/geo.json.

Только аэропорты с IATA-кодом, без закрытых. Дубль кода — побеждает более крупный (large >
medium > small > прочие) с регулярными рейсами. Порядок в файле = порядок выдачи автокомплита
внутри одной группы совпадений: крупные и с регулярными рейсами раньше.

Запуск (из корня репозитория): python3 scripts/build_airports.py [airports.csv]
Без аргумента CSV скачивается.
"""
import csv
import io
import json
import sys
import urllib.request
from pathlib import Path

URL = "https://davidmegginson.github.io/ourairports-data/airports.csv"
OUT = Path("core/airport_network.json")
TYPE_RANK = {"large_airport": 0, "medium_airport": 1, "small_airport": 2, "seaplane_base": 3, "heliport": 4}


def rank(row):
    return (TYPE_RANK.get(row["type"], 5), 0 if row["scheduled_service"] == "yes" else 1)


def build(text: str) -> dict:
    best = {}
    for row in csv.DictReader(io.StringIO(text)):
        code = (row.get("iata_code") or "").strip().upper()
        if len(code) != 3 or not code.isalpha() or row["type"] == "closed":
            continue
        if code not in best or rank(row) < rank(best[code]):
            best[code] = row
    ordered = sorted(best.items(), key=lambda kv: (rank(kv[1]), kv[0]))
    return {code: {"name": r["name"].strip(), "municipality": r["municipality"].strip(),
                   "country": r["iso_country"].strip()} for code, r in ordered}


def main() -> None:
    if len(sys.argv) > 1:
        text = Path(sys.argv[1]).read_text(encoding="utf-8")
    else:
        with urllib.request.urlopen(URL, timeout=60) as r:
            text = r.read().decode("utf-8")
    net = build(text)
    OUT.write_text(json.dumps(net, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    print(f"{OUT}: {len(net)} аэропортов, {OUT.stat().st_size / 1024:.0f} КБ")


if __name__ == "__main__":
    main()
