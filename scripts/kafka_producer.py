#!/usr/bin/env python3

import csv
import json
import time
import argparse
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable


def create_producer(bootstrap_servers: str, max_retries: int = 30) -> KafkaProducer:
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',
                retries=3
            )
            print(f"Successfully connected to Kafka at {bootstrap_servers}")
            return producer
        except NoBrokersAvailable:
            print(f"Attempt {attempt + 1}/{max_retries}: Kafka not ready, waiting...")
            time.sleep(2)
    
    raise Exception(f"Could not connect to Kafka after {max_retries} attempts")


def parse_row(row: dict) -> dict:
    return {
        'transaction_time': row['transaction_time'],
        'merch': row['merch'],
        'cat_id': row['cat_id'],
        'amount': float(row['amount']),
        'name_1': row['name_1'],
        'name_2': row['name_2'],
        'gender': row['gender'],
        'street': row['street'],
        'one_city': row['one_city'],
        'us_state': row['us_state'],
        'post_code': row['post_code'],
        'lat': float(row['lat']),
        'lon': float(row['lon']),
        'population_city': int(row['population_city']),
        'jobs': row['jobs'],
        'merchant_lat': float(row['merchant_lat']),
        'merchant_lon': float(row['merchant_lon']),
        'target': int(row['target'])
    }


def load_csv_to_kafka(
    csv_path: str,
    topic: str,
    bootstrap_servers: str,
    batch_size: int = 1000
) -> int:
    producer = create_producer(bootstrap_servers)
    
    total_sent = 0
    start_time = time.time()
    
    print(f"Starting to load data from {csv_path} to topic '{topic}'...")
    
    with open(csv_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        
        for row in reader:
            try:
                message = parse_row(row)
                key = message['us_state']
                
                producer.send(topic, key=key, value=message)
                total_sent += 1
                
                if total_sent % batch_size == 0:
                    producer.flush()
                    elapsed = time.time() - start_time
                    rate = total_sent / elapsed
                    print(f"Sent {total_sent} messages ({rate:.0f} msg/sec)")
                    
            except Exception as e:
                print(f"Error processing row {total_sent + 1}: {e}")
                continue
    
    producer.flush()
    producer.close()
    
    elapsed = time.time() - start_time
    print(f"\nCompleted! Sent {total_sent} messages in {elapsed:.2f} seconds")
    print(f"Average rate: {total_sent / elapsed:.0f} messages/second")
    
    return total_sent


def main():
    parser = argparse.ArgumentParser(
        description='Load CSV data to Kafka topic'
    )
    parser.add_argument(
        '--csv-path',
        type=str,
        default='/data/train.csv',
        help='Path to CSV file (default: /data/train.csv)'
    )
    parser.add_argument(
        '--topic',
        type=str,
        default='transactions',
        help='Kafka topic name (default: transactions)'
    )
    parser.add_argument(
        '--bootstrap-servers',
        type=str,
        default='kafka:29092',
        help='Kafka bootstrap servers (default: kafka:29092)'
    )
    parser.add_argument(
        '--batch-size',
        type=int,
        default=1000,
        help='Batch size for progress logging (default: 1000)'
    )
    
    args = parser.parse_args()
    
    load_csv_to_kafka(
        csv_path=args.csv_path,
        topic=args.topic,
        bootstrap_servers=args.bootstrap_servers,
        batch_size=args.batch_size
    )


if __name__ == '__main__':
    main()
