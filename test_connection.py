#!/usr/bin/env python3
"""
Connection Test Script
Tests connectivity to Kafka from within a container.
"""

import os
import sys
import socket
from kafka import KafkaProducer

def test_socket_connection(host, port):
    """Test basic socket connectivity"""
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(2)
        result = sock.connect_ex((host, port))
        sock.close()
        return result == 0
    except Exception as e:
        print(f"Socket test error: {e}")
        return False

def test_kafka_connection(bootstrap_servers):
    """Test Kafka connection"""
    try:
        print(f"Attempting to connect to {bootstrap_servers}...")
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            api_version=(0, 10, 1),
            request_timeout_ms=5000
        )
        # Try to get metadata to verify connection
        metadata = producer.list_topics(timeout=5)
        topics = list(metadata.topics.keys())
        producer.close()
        print(f"✓ Connection successful!")
        print(f"  Available topics: {topics if topics else '(none)'}")
        return True
    except Exception as e:
        print(f"✗ Connection failed: {e}")
        return False

if __name__ == '__main__':
    bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    
    # Parse host and port
    if ':' in bootstrap_servers:
        host, port = bootstrap_servers.split(':')
        port = int(port)
    else:
        host = bootstrap_servers
        port = 9092
    
    print("=" * 50)
    print("Kafka Connection Test")
    print("=" * 50)
    print(f"Bootstrap servers: {bootstrap_servers}")
    print(f"Host: {host}, Port: {port}")
    print()
    
    # Test 1: Socket connectivity
    print("Test 1: Socket connectivity...")
    if test_socket_connection(host, port):
        print("  ✓ Socket connection successful")
    else:
        print("  ✗ Socket connection failed")
        sys.exit(1)
    print()
    
    # Test 2: Kafka connection
    print("Test 2: Kafka connection...")
    if test_kafka_connection(bootstrap_servers):
        print("  ✓ Kafka connection successful")
        sys.exit(0)
    else:
        print("  ✗ Kafka connection failed")
        sys.exit(1)

