"""Write reference/exchange_rates.csv from AMLworld's own cross-currency payments.

The simulator uses one fixed rate per currency. Summing both sides weights large
payments, where rounding to cents matters least.

    python -m aml.clean.rates
"""
from datetime import date

from aml.common.spark import REFERENCE, get_spark, table_path

ISO = {
    "US Dollar": "USD", "Euro": "EUR", "Swiss Franc": "CHF", "Yuan": "CNY", "Shekel": "ILS",
    "Rupee": "INR", "UK Pound": "GBP", "Yen": "JPY", "Ruble": "RUB", "Bitcoin": "BTC",
    "Canadian Dollar": "CAD", "Australian Dollar": "AUD", "Mexican Peso": "MXN",
    "Saudi Riyal": "SAR", "Brazil Real": "BRL",
}


def main():
    spark = get_spark("rates")
    spark.read.format("delta").load(table_path("bronze", "amlworld_hi_small")).createOrReplaceTempView("a")
    rows = spark.sql("""
        with legs as (
          select receiving_currency cur, double(amount_paid) usd, double(amount_received) units
          from a where payment_currency = 'US Dollar' and receiving_currency <> 'US Dollar'
          union all
          select payment_currency, double(amount_received), double(amount_paid)
          from a where receiving_currency = 'US Dollar' and payment_currency <> 'US Dollar')
        select cur, sum(usd) / sum(units) rate, count(*) n from legs group by cur order by cur""").collect()
    with open(REFERENCE / "exchange_rates.csv", "w") as f:
        f.write(f"# Source: implied by IBM AMLworld HI-Small payments with US dollars on one side. Derived {date.today()} by aml.clean.rates.\n")
        f.write("currency,iso,usd_per_unit,payments_used\nUS Dollar,USD,1.0,0\n")
        for r in rows:
            f.write(f"{r.cur},{ISO[r.cur]},{r.rate:.8g},{r.n}\n")
    spark.stop()


if __name__ == "__main__":
    main()
