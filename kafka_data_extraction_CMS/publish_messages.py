"""
Kafka Message Publisher - Copy messages from Quality Kafka UI and publish to local Kafka
Updated for current workflow: manual copy-paste from quality Kafka
"""

import os
import json
import sys
from kafka import KafkaProducer
from kafka.errors import KafkaError
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092').split(',')

TOPIC_VIDEO_EVENTS = os.getenv('KAFKA_TOPIC_VIDEO_EVENTS', 'video-player-events-raw')
TOPIC_CONTENT_UPDATE = os.getenv('KAFKA_TOPIC_CONTENT_UPDATE', 'content_update')

def create_producer():
    """Create Kafka producer"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',
            retries=3
        )
        print(f"✓ Connected to Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
        return producer
    except KafkaError as e:
        print(f"✗ Failed to create producer: {e}")
        sys.exit(1)

def publish_video_event(producer, message_json):
    """Publish video event message"""
    try:
        message = json.loads(message_json)
        future = producer.send(TOPIC_VIDEO_EVENTS, value=message)
        result = future.get(timeout=10)
        print(f"  ✓ Video event published to partition {result.partition}, offset {result.offset}")
        return True
    except json.JSONDecodeError as e:
        print(f"  ✗ Invalid JSON: {e}")
        return False
    except Exception as e:
        print(f"  ✗ Error publishing: {e}")
        return False

def publish_content_update(producer, message_json):
    """Publish content update message"""
    try:
        message = json.loads(message_json)
        
        # Show model type if available
        model = message.get('model', 'unknown')
        model_info = f" (model={model})" if model != 'unknown' else ""
        
        future = producer.send(TOPIC_CONTENT_UPDATE, value=message)
        result = future.get(timeout=10)
        print(f"  ✓ Content update published{model_info} to partition {result.partition}, offset {result.offset}")
        return True
    except json.JSONDecodeError as e:
        print(f"  ✗ Invalid JSON: {e}")
        return False
    except Exception as e:
        print(f"  ✗ Error publishing: {e}")
        return False

def publish_from_file(producer, filepath, topic_type):
    """Publish messages from a JSON file (one message per line or array of messages)"""
    try:
        print(f"\n📂 Reading file: {filepath}")
        
        with open(filepath, 'r', encoding='utf-8') as f:
            content = f.read().strip()
            
            # Try to parse as array first
            try:
                messages = json.loads(content)
                if not isinstance(messages, list):
                    messages = [messages]
            except:
                # Try line-by-line JSON
                messages = []
                for line_num, line in enumerate(content.split('\n'), 1):
                    line = line.strip()
                    if line:
                        try:
                            messages.append(json.loads(line))
                        except json.JSONDecodeError as e:
                            print(f"  ⚠️  Skipping line {line_num}: Invalid JSON - {e}")
        
        print(f"📊 Found {len(messages)} messages to publish")
        
        if len(messages) == 0:
            print("✗ No valid messages found in file")
            return
        
        success_count = 0
        error_count = 0
        asset_count = 0
        rail_count = 0
        
        print(f"\n🚀 Publishing messages...")
        for i, message in enumerate(messages, 1):
            if topic_type == 'video':
                success = publish_video_event(producer, json.dumps(message))
            elif topic_type == 'content':
                success = publish_content_update(producer, json.dumps(message))
                # Track asset vs rail
                if success:
                    model = message.get('model', 'unknown')
                    if model == 'asset':
                        asset_count += 1
                    elif model == 'rail-placement':
                        rail_count += 1
            else:
                print(f"  ✗ Unknown topic type: {topic_type}")
                error_count += 1
                continue
            
            if success:
                success_count += 1
            else:
                error_count += 1
            
            # Progress update every 100 messages
            if i % 100 == 0:
                print(f"  📈 Progress: {i}/{len(messages)} messages processed...")
        
        print("\n" + "=" * 80)
        print("📊 PUBLISHING SUMMARY")
        print("=" * 80)
        print(f"Total messages: {len(messages)}")
        print(f"✓ Published successfully: {success_count}")
        print(f"✗ Failed: {error_count}")
        if topic_type == 'content':
            print(f"\nContent breakdown:")
            print(f"  - Assets: {asset_count}")
            print(f"  - Rails: {rail_count}")
        print("=" * 80)
        
    except FileNotFoundError:
        print(f"✗ File not found: {filepath}")
    except Exception as e:
        print(f"✗ Error reading file: {e}")

def bulk_paste_mode(producer, topic_type):
    """Bulk paste mode - paste multiple messages at once"""
    print("\n" + "=" * 80)
    print("BULK PASTE MODE")
    print("=" * 80)
    print("Paste multiple JSON messages:")
    print("  - One message per line, OR")
    print("  - Array of messages [...]")
    print("\nType 'DONE' on a new line when finished")
    print("=" * 80)
    
    lines = []
    while True:
        try:
            line = input()
            if line.strip().upper() == 'DONE':
                break
            lines.append(line)
        except EOFError:
            break
    
    if not lines:
        print("✗ No input received")
        return
    
    content = '\n'.join(lines)
    
    # Try to parse as array
    try:
        messages = json.loads(content)
        if not isinstance(messages, list):
            messages = [messages]
    except:
        # Try line-by-line
        messages = []
        for line_num, line in enumerate(content.split('\n'), 1):
            line = line.strip()
            if line:
                try:
                    messages.append(json.loads(line))
                except json.JSONDecodeError as e:
                    print(f"  ⚠️  Skipping line {line_num}: {e}")
    
    if not messages:
        print("✗ No valid JSON messages found")
        return
    
    print(f"\n📊 Found {len(messages)} messages")
    confirm = input(f"Publish all to {topic_type} topic? (yes/no): ").strip().lower()
    
    if confirm != 'yes':
        print("❌ Cancelled")
        return
    
    success_count = 0
    error_count = 0
    asset_count = 0
    rail_count = 0
    
    print(f"\n🚀 Publishing {len(messages)} messages...")
    for i, message in enumerate(messages, 1):
        if topic_type == 'video':
            success = publish_video_event(producer, json.dumps(message))
        elif topic_type == 'content':
            success = publish_content_update(producer, json.dumps(message))
            if success:
                model = message.get('model', 'unknown')
                if model == 'asset':
                    asset_count += 1
                elif model == 'rail-placement':
                    rail_count += 1
        
        if success:
            success_count += 1
        else:
            error_count += 1
        
        if i % 50 == 0:
            print(f"  📈 Progress: {i}/{len(messages)}...")
    
    print("\n" + "=" * 80)
    print("📊 PUBLISHING SUMMARY")
    print("=" * 80)
    print(f"✓ Published: {success_count}/{len(messages)}")
    print(f"✗ Failed: {error_count}")
    if topic_type == 'content':
        print(f"\nContent breakdown:")
        print(f"  - Assets: {asset_count}")
        print(f"  - Rails: {rail_count}")
    print("=" * 80)

def interactive_mode(producer):
    """Interactive mode - paste messages one by one or in bulk"""
    print("\n" + "=" * 80)
    print("KAFKA MESSAGE PUBLISHER - INTERACTIVE MODE")
    print("=" * 80)
    print("Quality Kafka URL: https://quality-kafka.lionsgateplay.net/")
    print("Local Kafka URL: http://localhost:8080/")
    print("=" * 80)
    print("\nChoose option:")
    print("  1. Paste single Video Event")
    print("  2. Paste single Content Update")
    print("  3. Bulk paste Video Events")
    print("  4. Bulk paste Content Updates")
    print("  5. Publish from file")
    print("  6. Exit")
    print("=" * 80)
    
    while True:
        choice = input("\nEnter choice (1-6): ").strip()
        
        if choice == '6':
            print("👋 Exiting...")
            break
        
        if choice == '5':
            filepath = input("Enter file path: ").strip()
            topic_type = input("Topic type (video/content): ").strip().lower()
            if topic_type in ['video', 'content']:
                publish_from_file(producer, filepath, topic_type)
            else:
                print("✗ Invalid topic type. Use 'video' or 'content'")
            continue
        
        if choice in ['3', '4']:
            # Bulk paste mode
            topic_type = 'video' if choice == '3' else 'content'
            bulk_paste_mode(producer, topic_type)
            continue
        
        if choice in ['1', '2']:
            # Single message mode
            topic_name = "Video Event" if choice == '1' else "Content Update"
            print(f"\nPaste your {topic_name} JSON message (press Enter twice when done):")
            print("-" * 80)
            
            lines = []
            empty_line_count = 0
            while True:
                line = input()
                if line:
                    lines.append(line)
                    empty_line_count = 0
                else:
                    empty_line_count += 1
                    if empty_line_count >= 2 or (lines and empty_line_count >= 1):
                        break
            
            if not lines:
                print("✗ No input received")
                continue
            
            message_json = '\n'.join(lines)
            
            if choice == '1':
                publish_video_event(producer, message_json)
            elif choice == '2':
                publish_content_update(producer, message_json)
        else:
            print("✗ Invalid choice")

def main():
    """Main entry point"""
    print("\n" + "=" * 80)
    print("🚀 KAFKA MESSAGE PUBLISHER")
    print("=" * 80)
    print("Copy messages from Quality Kafka and publish to local Kafka")
    print("=" * 80)
    
    if len(sys.argv) > 1:
        if sys.argv[1] == 'file':
            if len(sys.argv) < 4:
                print("\nUsage: python publish_messages.py file <filepath> <topic_type>")
                print("  topic_type: video or content")
                print("\nExample:")
                print("  python publish_messages.py file messages.json video")
                print("  python publish_messages.py file content_data.json content")
                sys.exit(1)
            
            producer = create_producer()
            publish_from_file(producer, sys.argv[2], sys.argv[3])
            producer.close()
        else:
            print("\nUsage:")
            print("  python publish_messages.py              # Interactive mode")
            print("  python publish_messages.py file <path> <type>  # Publish from file")
            print("\nFile format:")
            print("  - One JSON message per line, OR")
            print("  - JSON array of messages")
    else:
        producer = create_producer()
        interactive_mode(producer)
        producer.close()

if __name__ == "__main__":
    main()