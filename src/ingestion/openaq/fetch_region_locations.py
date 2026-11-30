"""OpenAQ locations with their country inside a bounding box (default Southeast Asia), for the station graph.

    python -m src.ingestion.openaq.fetch_region_locations [--bbox 92,-11,141,29]
"""
import argparse
import os

import pandas as pd

from src.common.config import DIM_DIR, require_env
from src.ingestion.base_producer import RateLimiter

BASE = "https://api.openaq.org/v3/locations"
LIMIT = 1000


def fetch(bbox):
    api = RateLimiter(min_interval=1.0)
    headers = {"X-API-Key": require_env("OPENAQ_API_KEY")}
    rows, page = [], 1
    while True:
        body = api.get(BASE, headers=headers, params={"bbox": bbox, "limit": LIMIT, "page": page}).json()
        for loc in body["results"]:
            c = loc.get("country") or {}
            rows.append({"location_id": loc["id"], "name": loc["name"], "country_code": c.get("code"),
                         "country": c.get("name"), "lat": loc["coordinates"]["latitude"],
                         "lon": loc["coordinates"]["longitude"], "is_mobile": loc["isMobile"]})
        found = body["meta"]["found"]
        # OpenAQ answers 404 past the last page, and "found" may be a string like ">1000"
        if len(body["results"]) < LIMIT or (isinstance(found, int) and page * LIMIT >= found):
            return pd.DataFrame(rows)
        page += 1


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bbox", default="92,-11,141,29", help="min_lon,min_lat,max_lon,max_lat")
    p.add_argument("--out", default=f"{DIM_DIR}/openaq_locations_sea.parquet")
    args = p.parse_args()
    df = fetch(args.bbox)
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    df.to_parquet(args.out, index=False)
    print(f"{len(df)} locations, {df['country_code'].nunique()} countries -> {args.out}")
    print(df["country_code"].value_counts().to_string())


if __name__ == "__main__":
    main()
