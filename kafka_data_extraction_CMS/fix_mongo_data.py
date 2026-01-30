from pymongo import MongoClient
import os
from dotenv import load_dotenv

load_dotenv()
client = MongoClient(os.getenv('MONGO_URI'))
db = client['updated_cms_analytics']

# Fix all asset documents
assets = db.content_metadata_raw.find({'model': 'asset'})

for asset in assets:
    raw_data = asset.get('raw_data', {})
    if 'data' in raw_data:
        cms_data = raw_data['data']
        
        # Extract and update
        updates = {
            'asset_id': cms_data.get('Asset_ID'),
            'asset_name': cms_data.get('Asset_Name'),
            'asset_type': cms_data.get('Asset_Type'),
            'studio_name': cms_data.get('Studio', {}).get('Studio_Name'),
            # ... extract other fields
        }
        
        db.content_metadata_raw.update_one(
            {'_id': asset['_id']},
            {'$set': updates}
        )

print("Migration complete!")