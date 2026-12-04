import os
import random
from datetime import datetime

os.makedirs("data/raw", exist_ok=True)

def generate_sales():
    output_path = "data/raw/daily_sales.dat"
    regions = ["BAJIO", "CDMX", "NORTE", "SUR"]
    currencies = ["MXN", "MXN", "USD", "USD", "EUR"]

    num_rows = 50_000
    print(f"Generating {num_rows:,} pipe-delimited records in {output_path}...")

    with open(output_path, "w", encoding="utf-8") as f:
        f.write("HDR|DAILY_SALES|20261203\n")
        for i in range(1, num_rows + 1):
            tx_id = f"TX-{i:07d}"
            # Se agrega intencionalmente espacios en blanco y minusculas para hacer ejercicio de limpieza con PySpark
            region = random.choice(["bajio", "CDMX", "Norte", "SUR "])
            currency = random.choice(currencies)
            amount = round(random.uniform(50.0, 15000.0), 2)
            # Se agrega cuantas sin saldo
            amt_str = "" if random.random() < 0.01 else f"{amount:.2f}"
            f.write(f"DTL|{tx_id}|{region}|{currency}|{amt_str}\n")
        f.write(f"TRL{num_rows}\n")

    print("done!")

if __name__ == "__main__":
    generate_sales()