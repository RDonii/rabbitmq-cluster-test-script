#!/usr/bin/env python3
"""
RabbitMQ Cluster Test Script
Tests connection, quorum queue operations, and failover scenarios
"""

import pika
import socket
import time
import sys
import json
from datetime import datetime

class RabbitMQClusterTest:
    def __init__(self, consul_service='main-rabbitmq-cluster.service.consul', 
                 username='guest', password='guest'):
        self.consul_service = consul_service
        self.username = username
        self.password = password
        self.connection = None
        self.channel = None
        
    def get_nodes_from_dns(self):
        """Get RabbitMQ node IPs from Consul DNS"""
        try:
            result = socket.getaddrinfo(
                self.consul_service, 5672,
                socket.AF_INET, socket.SOCK_STREAM
            )
            nodes = list(set([addr[4][0] for addr in result]))
            print(f"✓ DNS resolved nodes: {nodes}")
            return nodes
        except Exception as e:
            print(f"✗ DNS resolution failed: {e}")
            return []
    
    def connect(self):
        """Connect to RabbitMQ cluster via Consul DNS"""
        print("\n=== Testing Connection ===")
        nodes = self.get_nodes_from_dns()
        
        if not nodes:
            print("✗ No nodes available")
            return False
        
        for node in nodes:
            try:
                print(f"Trying to connect to {node}...")
                credentials = pika.PlainCredentials(self.username, self.password)
                params = pika.ConnectionParameters(
                    host=node,
                    port=5672,
                    credentials=credentials,
                    heartbeat=60,
                    connection_attempts=1,
                    socket_timeout=5
                )
                
                self.connection = pika.BlockingConnection(params)
                self.channel = self.connection.channel()
                print(f"✓ Connected to {node}")
                return True
                
            except Exception as e:
                print(f"✗ Failed to connect to {node}: {e}")
                continue
        
        print("✗ Could not connect to any node")
        return False
    
    def create_quorum_queue(self, queue_name='test-quorum-queue'):
        """Create a quorum queue"""
        print(f"\n=== Creating Quorum Queue '{queue_name}' ===")
        try:
            self.channel.queue_declare(
                queue=queue_name,
                durable=True,
                arguments={
                    'x-queue-type': 'quorum',
                    'x-quorum-initial-group-size': 3
                }
            )
            print(f"✓ Quorum queue '{queue_name}' created successfully")
            return True
        except Exception as e:
            print(f"✗ Failed to create queue: {e}")
            return False
    
    def publish_message(self, queue_name='test-quorum-queue', message=None):
        """Publish a message to the queue"""
        if message is None:
            message = {
                'timestamp': datetime.now().isoformat(),
                'data': 'Test message from cluster test script'
            }
        
        print(f"\n=== Publishing Message ===")
        try:
            body = json.dumps(message)
            self.channel.basic_publish(
                exchange='',
                routing_key=queue_name,
                body=body,
                properties=pika.BasicProperties(
                    delivery_mode=2,  # Persistent message
                    content_type='application/json'
                )
            )
            print(f"✓ Message published: {body}")
            return True
        except Exception as e:
            print(f"✗ Failed to publish: {e}")
            return False
    
    def consume_message(self, queue_name='test-quorum-queue'):
        """Consume a single message from the queue"""
        print(f"\n=== Consuming Message ===")
        try:
            method_frame, properties, body = self.channel.basic_get(
                queue=queue_name,
                auto_ack=False
            )
            
            if method_frame:
                print(f"✓ Message received: {body.decode()}")
                self.channel.basic_ack(method_frame.delivery_tag)
                print("✓ Message acknowledged")
                return body.decode()
            else:
                print("⚠ Queue is empty")
                return None
                
        except Exception as e:
            print(f"✗ Failed to consume: {e}")
            return None
    
    def get_queue_info(self, queue_name='test-quorum-queue'):
        """Get queue information"""
        print(f"\n=== Queue Information ===")
        try:
            result = self.channel.queue_declare(
                queue=queue_name,
                durable=True,
                passive=True  # Just check if exists
            )
            print(f"Queue: {queue_name}")
            print(f"  Messages: {result.method.message_count}")
            print(f"  Consumers: {result.method.consumer_count}")
            return result
        except Exception as e:
            print(f"✗ Failed to get queue info: {e}")
            return None
    
    def delete_queue(self, queue_name='test-quorum-queue'):
        """Delete the test queue"""
        print(f"\n=== Deleting Queue '{queue_name}' ===")
        try:
            self.channel.queue_delete(queue=queue_name)
            print(f"✓ Queue '{queue_name}' deleted")
            return True
        except Exception as e:
            print(f"✗ Failed to delete queue: {e}")
            return False
    
    def test_failover(self, queue_name='test-quorum-queue'):
        """Test connection failover"""
        print("\n=== Testing Failover ===")
        print("To test failover:")
        print("1. Stop one RabbitMQ node: systemctl stop rabbitmq-server")
        print("2. This script will try to reconnect")
        print("3. Messages should still be available")
        
        # Publish message
        test_msg = {
            'timestamp': datetime.now().isoformat(),
            'test': 'failover-test',
            'message': 'This message should survive node failure'
        }
        self.publish_message(queue_name, test_msg)
        
        print("\nWaiting 30 seconds... (Stop a node now if testing failover)")
        time.sleep(30)
        
        # Try to reconnect and consume
        print("\nAttempting to reconnect and retrieve message...")
        self.close()
        
        if self.connect():
            consumed = self.consume_message(queue_name)
            if consumed:
                print("✓ Failover test successful!")
                return True
        
        print("✗ Failover test failed")
        return False
    
    def close(self):
        """Close connection"""
        try:
            if self.channel:
                self.channel.close()
            if self.connection:
                self.connection.close()
            print("\n✓ Connection closed")
        except:
            pass

def main():
    """Run all tests"""
    print("=" * 60)
    print("RabbitMQ Cluster Test Script")
    print("=" * 60)
    
    # Initialize
    test = RabbitMQClusterTest()
    
    # Test 1: Connect
    if not test.connect():
        print("\n✗ Cannot proceed without connection")
        sys.exit(1)
    
    # Test 2: Create quorum queue
    queue_name = 'test-quorum-queue'
    test.create_quorum_queue(queue_name)
    
    # Test 3: Get queue info
    test.get_queue_info(queue_name)
    
    # Test 4: Publish messages
    print("\n=== Publishing Multiple Messages ===")
    for i in range(5):
        msg = {
            'id': i + 1,
            'timestamp': datetime.now().isoformat(),
            'data': f'Test message #{i + 1}'
        }
        test.publish_message(queue_name, msg)
        time.sleep(0.1)
    
    # Test 5: Get queue info again
    test.get_queue_info(queue_name)
    
    # Test 6: Consume messages
    print("\n=== Consuming Messages ===")
    for i in range(5):
        test.consume_message(queue_name)
        time.sleep(0.1)
    
    # Test 7: Verify queue is empty
    test.get_queue_info(queue_name)
    
    # Test 8: Optional failover test
    print("\n" + "=" * 60)
    response = input("Do you want to test failover? (yes/no): ").strip().lower()
    if response == 'yes':
        test.test_failover(queue_name)
    
    # Cleanup
    print("\n" + "=" * 60)
    response = input("Delete test queue? (yes/no): ").strip().lower()
    if response == 'yes':
        test.delete_queue(queue_name)
    
    # Close connection
    test.close()
    
    print("\n" + "=" * 60)
    print("✓ All tests completed!")
    print("=" * 60)

if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n✗ Interrupted by user")
        sys.exit(0)
    except Exception as e:
        print(f"\n✗ Unexpected error: {e}")
        sys.exit(1)
