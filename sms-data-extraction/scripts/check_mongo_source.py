
import os
from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()

client = MongoClient(os.getenv('MONGO_URI'))
db = client[os.getenv('MONGO_DB_NAME')]

print(f"Checking 'customers' collection in {db.name}...")

# Get one sample
doc = db.customers.find_one({'source': {'$exists': True}})
if doc:
    print("\nSample document with 'source':")
    print(f"ID: {doc.get('name')}")
    print(f"Source: {doc.get('source')}")
else:
    print("\nNo document found with 'source' field.")

# specific check for the user's ID if possible, or just general check
print("\nChecking first 5 documents:")
for doc in db.customers.find().limit(5):
    print(f"ID: {doc.get('name')} | Source: {doc.get('source')}")

# Check distinct values
print("\nDistinct 'source' values:")
print(db.customers.distinct('source'))
