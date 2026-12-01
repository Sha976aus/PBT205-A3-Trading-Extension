import argparse
import json
import pika

# 1. Read the start-up arguments
parser = argparse.ArgumentParser(description="Send one order to the exchange")
parser.add_argument("username")
parser.add_argument("endpoint")
parser.add_argument("side", choices=["BUY", "SELL"])
parser.add_argument("quantity", type=int)
parser.add_argument("price", type=float)
parser.add_argument("--stock", default="XYZ")   # NEW: which stock (optional)
args = parser.parse_args()

if args.quantity != 100:
    print("Quantity must be 100 for this assignment.")
    exit()

# 2. Pack the order into a form
order = {
    "user": args.username,
    "side": args.side,
    "quantity": args.quantity,
    "price": args.price,
    "stock": args.stock.upper(),   # NEW: the stock name
}

# 3. Connect to RabbitMQ
host, port = args.endpoint.split(":")
connection = pika.BlockingConnection(pika.ConnectionParameters(host=host, port=int(port)))
channel = connection.channel()

# 4. Set up the 'orders' topic
channel.exchange_declare(exchange="trading", exchange_type="topic")
channel.queue_declare(queue="orders", durable=True)
channel.queue_bind(exchange="trading", queue="orders", routing_key="orders")

# 5. Send the order, then exit
channel.basic_publish(exchange="trading", routing_key="orders", body=json.dumps(order))
print("Order sent:", order)
connection.close()