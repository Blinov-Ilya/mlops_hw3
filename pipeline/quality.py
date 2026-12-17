import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from pipeline.storage import DB


def check_data():
    """Читает витрину целиком, возвращает число нарушений в XCom, данные не меняет."""
    with sqlite3.connect(DB) as conn:
        df = pd.read_sql_query("SELECT * FROM labeled", conn)
    time = pd.to_datetime(df["transaction_time"], format="%Y-%m-%d %H:%M", errors="coerce")
    labels = df["target"].where(df["target"].isin([0, 1]))
    classes = labels.groupby(time.dt.to_period("M")).nunique()
    errors = {
        "Витрина не пуста": int(df.empty),
        "Нет пропусков в строке": int(df.isna().any(axis=1).sum()),
        "Дата и время корректны": int(time.isna().sum()),
        "Сумма больше нуля": int((~df["amount"].gt(0)).sum()),
        "Население города больше нуля": int((~df["population_city"].gt(0)).sum()),
        "Категория не пустая": int(df["cat_id"].fillna("").str.strip().eq("").sum()),
        "Метка равна 0 или 1": int((~df["target"].isin([0, 1])).sum()),
        "В каждом месяце есть оба класса (число месяцев с ошибкой)": int((classes != 2).sum()),
    }
    return {"rows": len(df), "errors": errors}


def write_report(checks):
    """По результатам проверок атомарно заменяет HTML, повтор не дописывает строки."""
    errors = checks["errors"]
    rows = pd.DataFrame({
        "Правило": list(errors),
        "Нарушений": list(errors.values()),
        "Статус": ["FAIL" if n else "OK" for n in errors.values()],
    })
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    html = f"""<!doctype html>
<html lang="ru"><meta charset="utf-8"><title>Качество данных</title>
<style>
body {{margin: 40px auto; max-width: 840px; font: 16px Arial; color: #172436}}
table {{border-collapse: collapse; width: 100%}}
th, td {{padding: 10px; text-align: left; border: 1px solid #ccd5de}}
th {{background: #eaf0f6}}
</style>
<h1>Качество данных в labeled</h1>
<p>{now} · Проверено строк: {checks["rows"]}</p>
{rows.to_html(index=False, border=0)}
</html>"""
    report = Path("output/reports/quality.html")
    tmp = report.with_suffix(".tmp")
    tmp.write_text(html, encoding="utf-8")
    tmp.replace(report)
    if any(errors.values()):
        raise ValueError("Есть нарушения, см. quality.html")
