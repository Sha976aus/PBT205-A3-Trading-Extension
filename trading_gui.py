import argparse
import json
import queue
import threading
import tkinter as tk
import pika

# Read the start-up argument (where RabbitMQ is)
parser = argparse.ArgumentParser()
parser.add_argument("endpoint")
args = parser.parse_args()
host, port = args.endpoint.split(":")

# A box where the listener drops trades for the window to pick up
inbox = queue.Queue()

# Listener: runs in the background and listens to the 'trades' topic
def listen_for_trades():
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=host, port=int(port)))
    channel = connection.channel()
    channel.exchange_declare(exchange="trading", exchange_type="topic")
    result = channel.queue_declare(queue="", exclusive=True)
    queue_name = result.method.queue
    channel.queue_bind(exchange="trading", queue=queue_name, routing_key="trades")

    def on_trade(ch, method, properties, body):
        inbox.put(json.loads(body))

    channel.basic_consume(queue=queue_name, on_message_callback=on_trade, auto_ack=True)
    channel.start_consuming()

threading.Thread(target=listen_for_trades, daemon=True).start()

# The window
window = tk.Tk()
window.title("Trading - Latest Prices")
window.geometry("450x300")

tk.Label(window, text="Latest Trade Prices", font=("Arial", 18, "bold")).pack(pady=10)

prices_frame = tk.Frame(window)
prices_frame.pack()
price_labels = {}

status = tk.Label(window, text="Waiting for trades...", font=("Arial", 10), fg="gray")
status.pack(side="bottom", pady=10)

# Every 0.2 seconds, check the box for new trades and update the window
def check_inbox():
    while not inbox.empty():
        trade = inbox.get()
        stock = trade.get("stock", "XYZ")
        if stock not in price_labels:
            price_labels[stock] = tk.Label(prices_frame, font=("Arial", 16))
            price_labels[stock].pack(pady=5)
        price_labels[stock].config(text=f"{stock}:  ${trade['price']:.2f}")
        status.config(text=f"Last trade: {trade['buyer']} bought {stock} from {trade['seller']}")
    window.after(200, check_inbox)

check_inbox()
window.mainloop()