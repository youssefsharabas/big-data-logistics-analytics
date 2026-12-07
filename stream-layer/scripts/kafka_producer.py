#!/usr/bin/env python3
"""
Task 1: Stream Simulation - Kafka Producer

This script reads the logistics CSV dataset and sends simulated real-time
events to a Kafka topic. It simulates time-based streaming by adding delays
between messages to mimic real-world data flow.

Requirements:
    pip install kafka-python pandas

Usage:
    python kafka_producer.py [--csv-path PATH] [--delay SECONDS] [--batch-size SIZE]
"""

import json
import time
import argparse
import logging
from datetime import datetime
from pathlib import Path

try:
    import pandas as pd
    from kafka import KafkaProducer
    from kafka.errors import KafkaError
except ImportError as e:
    print(f"Missing required package: {e}")
    print("Install with: pip install kafka-python pandas")
    exit(1)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class LogisticsEventProducer:
    """
    Kafka Producer for simulating real-time logistics events.
    
    Reads CSV data and sends JSON messages to Kafka topic with
    configurable delay to simulate real-time streaming.
    """
    
    def __init__(self, bootstrap_servers='localhost:9092', topic='logistics-events'):
        """
        Initialize the Kafka producer.
        
        Args:
            bootstrap_servers: Kafka broker address
            topic: Kafka topic to send messages to
        """
        self.topic = topic
        self.producer = None
        self.bootstrap_servers = bootstrap_servers
        
        self._connect()
    
    def _connect(self):
        """Establish connection to Kafka broker with retries."""
        max_retries = 10
        retry_delay = 5
        
        for attempt in range(max_retries):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    key_serializer=lambda k: k.encode('utf-8') if k else None,
                    acks='all',
                    retries=3,
                    batch_size=16384,
                    linger_ms=10
                )
                logger.info(f"✅ Connected to Kafka at {self.bootstrap_servers}")
                return
            except KafkaError as e:
                logger.warning(f"Attempt {attempt + 1}/{max_retries}: Cannot connect to Kafka: {e}")
                if attempt < max_retries - 1:
                    logger.info(f"Retrying in {retry_delay} seconds...")
                    time.sleep(retry_delay)
                else:
                    raise ConnectionError(f"Failed to connect to Kafka after {max_retries} attempts")
    
    def send_event(self, event_data, key=None):
        """
        Send a single event to Kafka.
        
        Args:
            event_data: Dictionary containing the event data
            key: Optional partition key (Asset_ID recommended)
        """
        try:
            # Add event timestamp for stream processing
            event_data['event_time'] = datetime.now().isoformat()
            event_data['ingestion_time'] = int(time.time() * 1000)  # milliseconds
            
            future = self.producer.send(
                self.topic,
                key=key,
                value=event_data
            )
            
            # Wait for confirmation (optional, can be async)
            record_metadata = future.get(timeout=10)
            
            return True
            
        except KafkaError as e:
            logger.error(f"Failed to send event: {e}")
            return False
    
    def stream_csv(self, csv_path, delay=0.1, batch_size=1, continuous=False, loops=1):
        """
        Stream CSV data to Kafka topic.
        
        Args:
            csv_path: Path to the CSV file
            delay: Delay between messages in seconds
            batch_size: Number of messages to send before delay
            continuous: If True, loop continuously
            loops: Number of times to loop through the data
        """
        logger.info(f"📂 Loading data from: {csv_path}")
        
        try:
            df = pd.read_csv(csv_path)
            logger.info(f"📊 Loaded {len(df)} records from CSV")
            logger.info(f"📋 Columns: {list(df.columns)}")
        except FileNotFoundError:
            logger.error(f"CSV file not found: {csv_path}")
            return
        except Exception as e:
            logger.error(f"Error reading CSV: {e}")
            return
        
        # Print banner
        print("\n" + "="*70)
        print("  🚚 LOGISTICS STREAM SIMULATION - KAFKA PRODUCER")
        print("="*70)
        print(f"  Topic: {self.topic}")
        print(f"  Records: {len(df)}")
        print(f"  Delay: {delay}s between batches of {batch_size}")
        print(f"  Loops: {'Infinite' if continuous else loops}")
        print("="*70 + "\n")
        
        sent_count = 0
        error_count = 0
        loop_count = 0
        
        try:
            while continuous or loop_count < loops:
                loop_count += 1
                logger.info(f"📤 Starting loop {loop_count}...")
                
                for idx, row in df.iterrows():
                    # Convert row to dictionary
                    event = row.to_dict()
                    
                    # Clean up NaN values
                    for key, value in event.items():
                        if pd.isna(value):
                            event[key] = None
                        elif isinstance(value, float) and value.is_integer():
                            event[key] = int(value)
                    
                    # Use Asset_ID as partition key for ordering
                    key = str(event.get('Asset_ID', 'unknown'))
                    
                    if self.send_event(event, key=key):
                        sent_count += 1
                        
                        # Progress logging
                        if sent_count % 100 == 0:
                            logger.info(f"📨 Sent {sent_count} events...")
                    else:
                        error_count += 1
                    
                    # Add delay between batches
                    if sent_count % batch_size == 0:
                        time.sleep(delay)
                
                logger.info(f"✅ Completed loop {loop_count}: {len(df)} events sent")
                
                if not continuous:
                    break
                    
                # Small delay between loops
                time.sleep(1)
                
        except KeyboardInterrupt:
            logger.info("\n⚠️  Interrupted by user")
        finally:
            self.producer.flush()
            self.producer.close()
            
            # Print summary
            print("\n" + "="*70)
            print("  📊 STREAMING SUMMARY")
            print("="*70)
            print(f"  Total Events Sent: {sent_count}")
            print(f"  Errors: {error_count}")
            print(f"  Loops Completed: {loop_count}")
            print("="*70 + "\n")


def main():
    """Main entry point for the Kafka producer script."""
    parser = argparse.ArgumentParser(
        description='Logistics Event Stream Simulator - Kafka Producer'
    )
    parser.add_argument(
        '--csv-path',
        type=str,
        default='./data/logistics_data.csv',
        help='Path to the logistics CSV file'
    )
    parser.add_argument(
        '--bootstrap-servers',
        type=str,
        default='localhost:9092',
        help='Kafka bootstrap servers (default: localhost:9092)'
    )
    parser.add_argument(
        '--topic',
        type=str,
        default='logistics-events',
        help='Kafka topic name (default: logistics-events)'
    )
    parser.add_argument(
        '--delay',
        type=float,
        default=0.1,
        help='Delay between batches in seconds (default: 0.1)'
    )
    parser.add_argument(
        '--batch-size',
        type=int,
        default=10,
        help='Number of messages per batch (default: 10)'
    )
    parser.add_argument(
        '--continuous',
        action='store_true',
        help='Run continuously (loop forever)'
    )
    parser.add_argument(
        '--loops',
        type=int,
        default=1,
        help='Number of times to loop through data (default: 1)'
    )
    
    args = parser.parse_args()
    
    # Validate CSV path
    csv_path = Path(args.csv_path)
    if not csv_path.exists():
        # Try alternate locations
        alt_paths = [
            Path('./data/logistics_data.csv'),
            Path('../batch-layer/data/logistics_data.csv'),
            Path('../data/logistics_data.csv'),
        ]
        for alt_path in alt_paths:
            if alt_path.exists():
                csv_path = alt_path
                logger.info(f"Using alternate path: {csv_path}")
                break
        else:
            logger.error(f"CSV file not found at: {args.csv_path}")
            logger.error("Please ensure the dataset is downloaded and accessible")
            exit(1)
    
    # Create producer and start streaming
    try:
        producer = LogisticsEventProducer(
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic
        )
        
        producer.stream_csv(
            csv_path=str(csv_path),
            delay=args.delay,
            batch_size=args.batch_size,
            continuous=args.continuous,
            loops=args.loops
        )
        
    except ConnectionError as e:
        logger.error(f"Connection failed: {e}")
        exit(1)
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        exit(1)


if __name__ == '__main__':
    main()
