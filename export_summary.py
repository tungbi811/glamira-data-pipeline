import pymongo
import json
import os
import time
import subprocess

# ── CONFIG ──────────────────────────────────────────
MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "countly"
COLLECTION = "summary"
OUTPUT_DIR = "/home/tungbi_dev/project/data/processed/summary"
BATCH_SIZE = 100000
GCS_PATH = "gs://unigap/glamira-data/processed/summary/"
# ────────────────────────────────────────────────────

ALWAYS_ARRAY_FIELDS = ["option", "cart_products"]

os.makedirs(OUTPUT_DIR, exist_ok=True)

client = pymongo.MongoClient(MONGO_URI)
db = client[DB_NAME]
collection = db[COLLECTION]

total = collection.count_documents({})
print(f"Total documents: {total:,}")
print(f"Batch size     : {BATCH_SIZE:,}")
print(f"Expected files : {(total // BATCH_SIZE) + 1}")
print("-" * 60)

start_time = time.time()
batch_num = 0
written = 0
upload_failed = []

def safe_str(val):
    if val is None:
        return ""
    return str(val)

def normalize_option(value):
    """Always convert option to standard array format with consistent keys"""
    if value is None or value == "" or value == []:
        return []
    elif isinstance(value, list):
        result = []
        for item in value:
            if isinstance(item, dict):
                if "option_label" in item:
                    result.append({
                        "option_label": safe_str(item.get("option_label")),
                        "option_id":    safe_str(item.get("option_id")),
                        "value_label":  safe_str(item.get("value_label")),
                        "value_id":     safe_str(item.get("value_id")),
                    })
                else:
                    for k, v in item.items():
                        result.append({
                            "option_label": safe_str(k),
                            "option_id":    "",
                            "value_label":  safe_str(v),
                            "value_id":     ""
                        })
            else:
                result.append({
                    "option_label": safe_str(item),
                    "option_id":    "",
                    "value_label":  "",
                    "value_id":     ""
                })
        return result
    elif isinstance(value, dict):
        return [
            {
                "option_label": safe_str(k),
                "option_id":    "",
                "value_label":  safe_str(v),
                "value_id":     ""
            }
            for k, v in value.items()
        ]
    elif isinstance(value, str):
        return []
    return []

def flatten_list(lst):
    """Dynamically flatten a list — return [] if empty"""
    if not lst:
        return []
    result = []
    for item in (lst or []):
        if isinstance(item, dict):
            flat_item = {}
            for k, v in item.items():
                if k == "option":
                    flat_item[k] = normalize_option(v)
                elif isinstance(v, list):
                    flat_item[k] = flatten_list(v)
                elif isinstance(v, dict):
                    flat_item[k] = flatten_list([v])
                else:
                    flat_item[k] = safe_str(v)
            result.append(flat_item)
        else:
            result.append(safe_str(item))
    return result

def flatten_doc(doc):
    result = {}
    for key, value in doc.items():
        if key == "_id":
            result[key] = str(value)
        elif key == "option":
            result[key] = normalize_option(value)
        elif isinstance(value, list):
            result[key] = flatten_list(value)
        elif isinstance(value, dict):
            result[key] = flatten_list([value])
        else:
            result[key] = safe_str(value)

    # Always ensure REPEATED RECORD fields exist as arrays
    for field in ALWAYS_ARRAY_FIELDS:
        if field not in result or result[field] is None:
            result[field] = []

    return result

cursor = collection.find({}, no_cursor_timeout=True).batch_size(BATCH_SIZE)

try:
    batch = []
    for doc in cursor:
        batch.append(flatten_doc(doc))

        if len(batch) >= BATCH_SIZE:
            batch_num += 1
            filename = f"{OUTPUT_DIR}/summary_part_{batch_num:04d}.jsonl"

            with open(filename, "w", encoding="utf-8") as f:
                for record in batch:
                    f.write(json.dumps(record, default=str) + "\n")

            written += len(batch)
            elapsed = time.time() - start_time
            rate = written / elapsed
            remaining = (total - written) / rate if rate > 0 else 0

            print(f"[{batch_num}] Written {written:,}/{total:,} | Rate: {rate:.0f} docs/s | ETA: {remaining/60:.1f} min")
            print(f"  → Uploading to GCS...")

            result = subprocess.run(
                ["gcloud", "storage", "cp", filename, GCS_PATH],
                capture_output=True,
                text=True
            )

            if result.returncode == 0:
                print(f"  → Uploaded successfully!")
                os.remove(filename)
            else:
                print(f"  → Upload FAILED: {result.stderr[:200]}")
                upload_failed.append(filename)

            batch = []

    # Handle remaining documents
    if batch:
        batch_num += 1
        filename = f"{OUTPUT_DIR}/summary_part_{batch_num:04d}.jsonl"

        with open(filename, "w", encoding="utf-8") as f:
            for record in batch:
                f.write(json.dumps(record, default=str) + "\n")

        written += len(batch)
        print(f"[{batch_num}] Final batch — written {written:,}/{total:,}")
        print(f"  → Uploading to GCS...")

        result = subprocess.run(
            ["gcloud", "storage", "cp", filename, GCS_PATH],
            capture_output=True,
            text=True
        )

        if result.returncode == 0:
            print(f"  → Uploaded successfully!")
            os.remove(filename)
        else:
            print(f"  → Upload FAILED: {result.stderr[:200]}")
            upload_failed.append(filename)

finally:
    cursor.close()
    client.close()

elapsed = time.time() - start_time
hours = int(elapsed // 3600)
minutes = int((elapsed % 3600) // 60)
seconds = int(elapsed % 60)

print(f"\n{'='*60}")
print(f"DONE!")
print(f"  Total written  : {written:,}")
print(f"  Total files    : {batch_num}")
print(f"  Upload failed  : {len(upload_failed)}")
print(f"  Total time     : {hours}h {minutes}m {seconds}s")
print(f"  GCS path       : {GCS_PATH}")
if upload_failed:
    print(f"\nFailed uploads — retry manually:")
    for f in upload_failed:
        print(f"  gcloud storage cp {f} {GCS_PATH}")
print(f"{'='*60}")
