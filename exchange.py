import argparse
import json
import os
import pika
from audit_log import log_order, log_trade

# File where the order book is saved (NEW - survives a restart)
ORDER_BOOK_FILE = "order_book.json"


# Read the order book from the file when the exchange starts (NEW)
def load_order_book():
    if os.path.exists(ORDER_BOOK_FILE):
        with open(ORDER_BOOK_FILE, "r") as f:
            data = json.load(f)
        print("Restored order book from file:", data)
        return data.get("buy", {}), data.get("sell", {})
    return {}, {}


# Write the order book to the file after every change (NEW)
def save_order_book():
    with open(ORDER_BOOK_FILE, "w") as f:
        json.dump({"buy": buy_orders, "sell": sell_orders}, f, indent=2)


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
channel.exchange_declare(exchange="trading", exchange_type="topic")
channel.queue_declare(queue="orders", durable=True)
channel.queue_bind(exchange="trading", queue="orders", routing_key="orders")

# Order books for each stock (NEW - loaded from the file, not empty)
buy_orders, sell_orders = load_order_book()


# Announce and record a completed trade
def publish_trade(stock, buyer, seller, price):
    trade = {
        "stock": stock,
        "buyer": buyer,
        "seller": seller,
        "price": price,
        "quantity": 100
    }
    channel.basic_publish(exchange="trading", routing_key="trades", body=json.dumps(trade))
    log_trade(trade)
    print("TRADE DONE:", trade)


# Process incoming orders
def on_order(ch, method, properties, body):
    order = json.loads(body)
    stock = order.get("stock", "XYZ")
    print("Received order:", order)
    log_order(order)

    buys = buy_orders.setdefault(stock, [])
    sells = sell_orders.setdefault(stock, [])

    if order["side"] == "BUY":
        for sell in sells:
            if sell["price"] <= order["price"]:
                sells.remove(sell)
                save_order_book()   # NEW
                publish_trade(stock, order["user"], sell["user"], sell["price"])
                return
        buys.append(order)
        save_order_book()   # NEW
        print("No match. Waiting", stock, "buyers:", buys)

    else:
        for buy in buys:
            if buy["price"] >= order["price"]:
                buys.remove(buy)
                save_order_book()   # NEW
                publish_trade(stock, buy["user"], order["user"], buy["price"])
                return
        sells.append(order)
        save_order_book()   # NEW
        print("No match. Waiting", stock, "sellers:", sells)


# Start listening for orders
channel.basic_consume(queue="orders", on_message_callback=on_order, auto_ack=True)
print("Exchange running... press Ctrl+C to stop")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    print("Exchange stopped.")
    connection.close()