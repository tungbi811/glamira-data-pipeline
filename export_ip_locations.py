import pymongo
import csv

client = pymongo.MongoClient("mongodb://localhost:27017")
db = client["countly"]

print("Exporting ip_locations...")
output = "/home/tungbi_dev/project/data/processed/ip_locations.csv"

with open(output, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["ip", "country_code", "country_name", "region", "city"])
    writer.writeheader()
    for doc in db.ip_locations.find({}, {"_id": 0, "ip": 1, "country_code": 1, "country_name": 1, "region": 1, "city": 1}):
        writer.writerow(doc)

print("Done!")
client.close()
