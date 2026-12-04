import json
import os
from datetime import datetime
import requests

os.makedirs("data/raw", exist_ok=True)

def fetch_rates():
    # Updated official Frankfurter API endpoint
    url = "https://api.frankfurter.dev/v1/latest"
    headers = {"User-Agent": "fx-sales-pipeline/1.0"}
    print(f"Calling FX API: {url}")
    
    response = requests.get(url, headers=headers, timeout=10)
    response.raise_for_status()
    data = response.json()

    # Cross-rate math: 1 EUR -> MXN, and 1 USD -> (EUR->MXN / EUR->USD)
    eur_to_mxn = round(data["rates"]["MXN"], 4)
    usd_to_mxn = round(data["rates"]["MXN"] / data["rates"]["USD"], 4)

    records = [
        {
            "currency": "USD",
            "mxn_rate": usd_to_mxn,
            "rate_date": data["date"],
            "fetched_at": datetime.now().isoformat()
        },
        {
            "currency": "EUR",
            "mxn_rate": eur_to_mxn,
            "rate_date": data["date"],
            "fetched_at": datetime.now().isoformat()
        },
        {
            "currency": "MXN",
            "mxn_rate": 1.0,
            "rate_date": data["date"],
            "fetched_at": datetime.now().isoformat()
        }
    ]

    output_path = "data/raw/fx_rates.json"
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(records, f, indent=2)

    print(f"Saved live rates to {output_path}: USD={usd_to_mxn} MXN | EUR={eur_to_mxn} MXN")

if __name__ == "__main__":
    fetch_rates()
