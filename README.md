# RabbitMQ Cluster Test Script

A Python utility to test RabbitMQ cluster operations with Consul-based service discovery. This script validates cluster connectivity, quorum queue functionality, message persistence, and failover scenarios.

## Features

- ✅ Automatic node discovery via Consul DNS
- ✅ Connection failover and retry logic
- ✅ Quorum queue creation and management
- ✅ Message publishing with persistence
- ✅ Message consumption with acknowledgment
- ✅ Queue statistics and monitoring
- ✅ Cluster failover testing

## Prerequisites

- Python 3.6+
- RabbitMQ cluster (3+ nodes recommended)
- Consul service discovery configured
- RabbitMQ service registered in Consul as `main-rabbitmq-cluster`

## Installation

```bash
# Install dependencies
pip install pika

# Or use requirements.txt
pip install -r requirements.txt
```

**requirements.txt:**
```
pika==1.3.2
```

## Configuration

### Default Settings

- **Consul Service:** `main-rabbitmq-cluster.service.consul`
- **RabbitMQ Port:** `5672`
- **Username:** `guest`
- **Password:** `guest`
- **Queue Name:** `test-quorum-queue`

### Custom Configuration

Edit the script or modify the initialization:

```python
test = RabbitMQClusterTest(
    consul_service='your-rabbitmq-service.service.consul',
    username='admin',
    password='secure-password'
)
```

## Usage

### Basic Test Run

```bash
python main.py
```

This will automatically:
1. Discover RabbitMQ nodes via Consul DNS
2. Connect to an available node
3. Create a quorum queue with 3 replicas
4. Publish 5 test messages
5. Display queue statistics
6. Consume all messages
7. Optionally test failover
8. Clean up resources

### Testing Failover

When prompted with "Do you want to test failover?", choose `yes`:

1. Script publishes a test message
2. Wait 30 seconds while the script pauses
3. During this time, stop one RabbitMQ node:
   ```bash
   systemctl stop rabbitmq-server
   ```
4. Script attempts reconnection and message retrieval
5. Verifies message persistence across node failure

### Manual Testing

```python
from main import RabbitMQClusterTest

# Initialize
test = RabbitMQClusterTest()

# Connect
test.connect()

# Create queue
test.create_quorum_queue('my-queue')

# Publish message
test.publish_message('my-queue', {'data': 'Hello World'})

# Consume message
message = test.consume_message('my-queue')

# Get queue info
test.get_queue_info('my-queue')

# Cleanup
test.delete_queue('my-queue')
test.close()
```

## DNS Configuration

Ensure Consul DNS is accessible. Test with:

```bash
# Query Consul DNS directly
dig @127.0.0.1 -p 8600 main-rabbitmq-cluster.service.consul

# Or using system DNS (if configured)
dig main-rabbitmq-cluster.service.consul
```

Expected output:
```
main-rabbitmq-cluster.service.consul. 0 IN A 10.105.0.6
main-rabbitmq-cluster.service.consul. 0 IN A 10.106.0.56
main-rabbitmq-cluster.service.consul. 0 IN A 10.107.0.56
```

## Output Example

```
============================================================
RabbitMQ Cluster Test Script
============================================================

=== Testing Connection ===
✓ DNS resolved nodes: ['10.105.0.6', '10.106.0.56', '10.107.0.56']
Trying to connect to 10.105.0.6...
✓ Connected to 10.105.0.6

=== Creating Quorum Queue 'test-quorum-queue' ===
✓ Quorum queue 'test-quorum-queue' created successfully

=== Queue Information ===
Queue: test-quorum-queue
  Messages: 0
  Consumers: 0

=== Publishing Multiple Messages ===
✓ Message published: {"id": 1, "timestamp": "2025-11-24T10:45:32.123456", ...}
✓ Message published: {"id": 2, "timestamp": "2025-11-24T10:45:32.234567", ...}
...

=== Consuming Messages ===
✓ Message received: {"id": 1, ...}
✓ Message acknowledged
...

✓ All tests completed!
```

## Troubleshooting

### DNS Resolution Fails

**Problem:** `✗ DNS resolution failed`

**Solutions:**
- Verify Consul agent is running: `systemctl status consul`
- Check DNS configuration: `/etc/resolv.conf` should include Consul
- Test DNS manually: `dig @127.0.0.1 -p 8600 main-rabbitmq-cluster.service.consul`

### Connection Fails

**Problem:** `✗ Could not connect to any node`

**Solutions:**
- Verify RabbitMQ is running: `rabbitmqctl status`
- Check firewall rules for port 5672
- Test connectivity: `telnet 10.105.0.6 5672`
- Verify credentials are correct

### Queue Creation Fails

**Problem:** `✗ Failed to create queue`

**Solutions:**
- Ensure cluster has quorum (2+ nodes for 3-node cluster)
- Check RabbitMQ logs: `journalctl -u rabbitmq-server -f`
- Verify cluster status: `rabbitmqctl cluster_status`

### Messages Not Persisting

**Problem:** Messages lost after node failure

**Solutions:**
- Confirm using quorum queues (not classic queues)
- Check `x-queue-type: quorum` in queue arguments
- Verify cluster has sufficient nodes for quorum

## Best Practices

1. **Always use quorum queues** for production workloads requiring durability
2. **Monitor queue statistics** to detect issues early
3. **Test failover regularly** to ensure cluster resilience
4. **Configure proper credentials** - avoid using default `guest/guest`
5. **Implement retry logic** in production applications
6. **Use persistent messages** with `delivery_mode=2`

## Architecture

```
Application
    ↓
Consul DNS Query
    ↓
[10.105.0.6, 10.106.0.56, 10.107.0.56]
    ↓
Connect to available node
    ↓
RabbitMQ Quorum Queue (replicated across all nodes)
```

## Related Documentation

- [RabbitMQ Quorum Queues](https://www.rabbitmq.com/quorum-queues.html)
- [Consul DNS Interface](https://developer.hashicorp.com/consul/docs/discovery/dns)
- [RabbitMQ Clustering Guide](https://www.rabbitmq.com/clustering.html)
- [Pika Documentation](https://pika.readthedocs.io/)

## License

MIT License - Feel free to modify and use in your projects.

## Contributing

Contributions welcome! Please test thoroughly before submitting pull requests.