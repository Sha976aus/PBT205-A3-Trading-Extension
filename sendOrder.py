import argparse
import json
import sys
import pika
import pika.exceptions

# 1. Read the start-up arguments
parser = argparse.ArgumentParser(description="Send one order to the exchange")
parser.add_argument("username")
parser.add_argument("endpoint")
parser.add_argument("side", choices=["BUY", "SELL"])
parser.add_argument("quantity", type=int)
parser.add_argument("price", type=float)
parser.add_argument("--stock", default="XYZ")
args = parser.parse_args()

# 2. Check the order is valid (NEW)
if args.quantity != 100:
    print("Error: quantity must be 100 for this assignment.")
    sys.exit(1)

if args.price <= 0:
    print("Error: price must be greater than 0.")
    sys.exit(1)

# 3. Check the endpoint looks like host:port (NEW - fixes Test 10)
parts = args.endpoint.split(":")
if len(parts) != 2 or not parts[1].isdigit():
    print("Error: endpoint must look like host:port, for example localhost:5672")
    sys.exit(1)
host = parts[0]
port = int(parts[1])

# 4. Pack the order into a form
order = {
    "user": args.username,
    "side": args.side,
    "quantity": args.quantity,
    "price": args.price,
    "stock": args.stock.upper(),
}

# 5. Connect to RabbitMQ (NEW - friendly message if it is not running)
try:
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=host, port=port))
except pika.exceptions.AMQPConnectionError:
    print(f"Error: cannot reach RabbitMQ at {host}:{port}. Is Docker running?")
    sys.exit(1)
channel = connection.channel()

# 6. Set up the 'orders' topic
channel.exchange_declare(exchange="trading", exchange_type="topic")
channel.queue_declare(queue="orders", durable=True)
channel.queue_bind(exchange="trading", queue="orders", routing_key="orders")

# 7. Send the order, then exit
channel.basic_publish(exchange="trading", routing_key="orders", body=json.dumps(order))
print("Order sent:", order)
connection.close()