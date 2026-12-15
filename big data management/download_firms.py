import os
import time
from datetime import date, timedelta
import requests

MAPKEY = "8de26a5b462f6c9c82a31ccbc097c213"
SENSOR = "VIIRS_NOAA20_SP"
AREA = "world"

# VIIRS NOAA-20 SP archive (window from 2018-04-01 to 2026-08-31)
START_DATE = date(2023, 1, 1)

os.makedirs("data", exist_ok=True)

def get_resume_state(output_file: str):
  if not os.path.exists(output_file) or os.path.getsize(output_file) == 0:
    return 0, START_DATE, False

  with open(output_file, "r", encoding="utf-8") as f:
    lines = f.read().splitlines()

  if len(lines) <= 1:
    return 0, START_DATE, False

  # find the last downloaded acq_date
  existing_rows = len(lines) - 1
  header = lines[0].split(",")
  date_idx = header.index("acq_date")
  last_date_str = lines[-1].split(",")[date_idx]
  last_date = date.fromisoformat(last_date_str) + timedelta(days=1)
  return existing_rows, last_date, True

def download_dataset(target_rows: int, output_file: str):
  total_rows, current_date, header_written = get_resume_state(output_file)

  if total_rows >= target_rows:
    print(f"{output_file} already has {total_rows:,} rows. Skipping.")
    return

  print(
      f"--- Resuming {output_file} from {current_date} ({total_rows:,} /"
      f" {target_rows:,} rows) ---"
  )

  with open(output_file, "a", encoding="utf-8") as f:
    while total_rows < target_rows:
      url = f"https://firms.modaps.eosdis.nasa.gov/api/area/csv/{MAPKEY}/{SENSOR}/{AREA}/5/{current_date.isoformat()}"
      try:
        response = requests.get(url, timeout=30)
      except requests.RequestException as e:
        print(f"Network error: {e}. Retrying in 5s...")
        time.sleep(5)
        continue

      if response.status_code == 429 or "exceeded" in response.text.lower():
        print("Rate limit hit, waiting 60s before resuming...")
        time.sleep(60)
        continue

      if response.status_code != 200:
        print(
            f"Error {response.status_code} on {current_date}: {response.text}"
        )
        time.sleep(5)
        continue

      lines = response.text.strip().splitlines()
      if len(lines) <= 1:
        current_date += timedelta(days=5)
        continue

      if not header_written:
        f.write(lines[0] + "\n")
        header_written = True

      data_lines = lines[1:]
      remaining = target_rows - total_rows
      if len(data_lines) > remaining:
        data_lines = data_lines[:remaining]

      f.write("\n".join(data_lines) + "\n")
      f.flush()  # Immediately commit chunk to disk
      total_rows += len(data_lines)
      current_date += timedelta(days=5)

      print(
          f"Fetched up to {current_date} | Total rows: {total_rows:,} /"
          f" {target_rows:,}"
      )
      time.sleep(0.5)

  print(f"{output_file} has {total_rows:,} rows.\n")

if __name__ == "__main__":
  download_dataset(1_000_000, "data/firms_1m.csv")
  download_dataset(10_000_000, "data/firms_10m.csv")
