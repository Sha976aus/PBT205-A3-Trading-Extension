import argparse
import json
import pika
from audit_log import log_order, log_trade

# Read the start-up argument
parser = argparse.ArgumentParser()
parser.add_argument("endpoint")
args = parser.parse_args()

# Connect to RabbitMQ
host, port = args.endpoint.split(":")
connection = pika.BlockingConnection(
    pika.ConnectionParameters(host=host, port=int(port))
)
channel = connection.channel()

# Configure RabbitMQ
channel.exchange_declare(
    exchange="trading", exchange_type="topic"
)
channel.queue_declare(queue="orders", durable=True)
channel.queue_bind(
    exchange="trading",
    queue="orders",
    routing_key="orders"
)

# Order books for each stock
buy_orders = {}
sell_orders = {}


# Announce and record a completed trade
def publish_trade(stock, buyer, seller, price):
    trade = {
        "stock": stock,
        "buyer": buyer,
        "seller": seller,
        "price": price,
        "quantity": 100
    }

    channel.basic_publish(
        exchange="trading",
        routing_key="trades",
        body=json.dumps(trade)
    )

    # Record completed trade in audit log
    log_trade(trade)

    print("TRADE DONE:", trade)


# Process incoming orders
def on_order(ch, method, properties, body):
    order = json.loads(body)
    stock = order.get("stock", "XYZ")

    print("Received order:", order)

    # Record received order in audit log
    log_order(order)

    buys = buy_orders.setdefault(stock, [])
    sells = sell_orders.setdefault(stock, [])

    if order["side"] == "BUY":
        for sell in sells:
            if sell["price"] <= order["price"]:
                sells.remove(sell)

                publish_trade(
                    stock,
                    order["user"],
                    sell["user"],
                    sell["price"]
                )
                return

        buys.append(order)
        print("No match. Waiting", stock, "buyers:", buys)

    else:
        for buy in buys:
            if buy["price"] >= order["price"]:
                buys.remove(buy)

                publish_trade(
                    stock,
                    buy["user"],
                    order["user"],
                    buy["price"]
                )
                return

        sells.append(order)
        print("No match. Waiting", stock, "sellers:", sells)


# Start listening for orders
channel.basic_consume(
    queue="orders",
    on_message_callback=on_order,
    auto_ack=True
)

print("Exchange running... press Ctrl+C to stop")

try:
    channel.start_consuming()

except KeyboardInterrupt:
    print("Exchange stopped.")
    connection.close()