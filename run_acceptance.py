import argparse
import hashlib
import inspect
import json
import os
from pathlib import Path
import platform
import shlex
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pika

SOURCES = ['exchange.py', 'sendOrder.py', 'audit_log.py', 'trading_gui.py']
CASES = []


def case(number, title, expected, source, start, end):
    def decorate(fn):
        CASES.append((number, title, expected, source, start, end, fn))
        return fn
    return decorate


class Check:
    def __init__(self, args, number):
        self.args = args
        self.directory = args.output / 'work' / f'T{number:02d}'
        self.directory.mkdir(parents=True, exist_ok=True)
        for name in SOURCES:
            shutil.copy2(args.repo / name, self.directory / name)
        self.transcript = []
        self.processes = []
        self.handles = []
        self.exchange = None
        self.exchange_number = 0
        self.connection = pika.BlockingConnection(pika.ConnectionParameters(
            host=args.host, port=args.port, socket_timeout=3, blocked_connection_timeout=3))
        self.channel = self.connection.channel()
        self.channel.queue_delete(queue='orders')
        self.channel.exchange_delete(exchange='trading')
        self.channel.exchange_declare(exchange='trading', exchange_type='topic')
        self.channel.queue_declare(queue='orders', durable=True)
        self.channel.queue_bind(exchange='trading', queue='orders', routing_key='orders')
        self.trade_queue = self.channel.queue_declare(queue='', exclusive=True).method.queue
        self.channel.queue_bind(exchange='trading', queue=self.trade_queue, routing_key='trades')

    def note(self, text):
        self.transcript.append(str(text))

    def command(self, command, timeout=12):
        self.note('$ ' + ' '.join(map(str, command)))
        result = subprocess.run(command, cwd=self.directory, capture_output=True, text=True,
                                timeout=timeout, env={**os.environ, 'PYTHONUNBUFFERED': '1'})
        self.note('exit_code=' + str(result.returncode))
        if result.stdout:
            self.note(result.stdout.rstrip())
        if result.stderr:
            self.note(result.stderr.rstrip())
        return result

    def cli(self, side='BUY', quantity='100', price='10', user='Nguyen', stock='XYZ', endpoint=None):
        return self.command([sys.executable, 'sendOrder.py', user,
                             endpoint or self.args.endpoint, side, str(quantity), str(price),
                             '--stock', stock])

    def start(self):
        self.exchange_number += 1
        path = self.directory / f'exchange_{self.exchange_number}.log'
        handle = path.open('w')
        command = [sys.executable, '-u', 'exchange.py', self.args.endpoint]
        self.note('$ ' + ' '.join(command))
        self.exchange = subprocess.Popen(command, cwd=self.directory, stdout=handle,
                                         stderr=subprocess.STDOUT)
        self.processes.append((self.exchange, path))
        self.handles.append(handle)
        limit = time.monotonic() + 5
        while time.monotonic() < limit:
            if 'Exchange running' in path.read_text():
                return
            if self.exchange.poll() is not None:
                raise RuntimeError('Exchange failed to start: ' + path.read_text())
            time.sleep(0.03)
        raise RuntimeError('Exchange startup timeout')

    def stop_exchange(self):
        if self.exchange and self.exchange.poll() is None:
            self.exchange.terminate()
            self.exchange.wait(timeout=5)
            self.note('Stopped exchange process; broker remains running.')

    def publish(self, data):
        body = data if isinstance(data, str) else json.dumps(data)
        self.note('Publish raw order: ' + body)
        self.channel.basic_publish(exchange='trading', routing_key='orders', body=body)
        self.connection.process_data_events(time_limit=0.03)

    def order(self, user='Nguyen', side='BUY', price=10, quantity=100, stock='XYZ', **extra):
        data = dict(user=user, side=side, quantity=quantity, price=price, stock=stock, **extra)
        self.publish(data)
        return data

    def wait_orders(self, count, timeout=2):
        limit = time.monotonic() + timeout
        while time.monotonic() < limit:
            if len([x for x in self.audit() if x['event'] == 'ORDER']) >= count:
                time.sleep(0.03)
                return True
            if self.exchange and self.exchange.poll() is not None:
                return False
            time.sleep(0.03)
        return False

    def trade(self, timeout=1.2):
        limit = time.monotonic() + timeout
        while time.monotonic() < limit:
            method, props, body = self.channel.basic_get(self.trade_queue, auto_ack=True)
            if method:
                trade = json.loads(body)
                self.note('Observed trade: ' + json.dumps(trade))
                return trade
            time.sleep(0.03)
        self.note('No trade received within the observation window.')
        return None

    def audit(self):
        path = self.directory / 'audit_log.jsonl'
        if not path.exists():
            return []
        lines = path.read_text().splitlines()
        try:
            return [json.loads(line) for line in lines]
        except json.JSONDecodeError:
            time.sleep(0.02)
            return [json.loads(line) for line in path.read_text().splitlines()]

    def logs(self):
        return '\n'.join(path.read_text() for _, path in self.processes if path.exists())

    def finish(self):
        for process, path in self.processes:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            self.note(f'--- {path.name} ---\n{path.read_text().rstrip()}')
        for handle in self.handles:
            handle.close()
        if self.audit():
            self.note('--- audit_log.jsonl ---\n' + '\n'.join(json.dumps(x) for x in self.audit()))
        if self.connection.is_open:
            self.connection.close()


@case(1, 'Python source compilation', 'All four application files compile without syntax errors.', 'exchange.py', 1, 12)
def t01(c):
    r = c.command([sys.executable, '-m', 'py_compile', *SOURCES])
    return r.returncode == 0, 'All four files compiled.' if r.returncode == 0 else 'Compilation failed.'


@case(2, 'Unmatched buy order', 'A valid BUY order waits without producing a trade or stopping the exchange.', 'exchange.py', 69, 83)
def t02(c):
    c.start()
    r = c.cli()
    c.wait_orders(1)
    trade = c.trade(0.4)
    ok = r.returncode == 0 and trade is None and 'buyers:' in c.logs() and c.exchange.poll() is None
    return ok, 'BUY entered the waiting book; no trade was emitted.' if ok else 'Waiting BUY was not confirmed.'


@case(3, 'Unmatched sell order', 'A valid SELL order waits without producing a trade or stopping the exchange.', 'exchange.py', 85, 99)
def t03(c):
    c.start()
    r = c.cli(side='SELL')
    c.wait_orders(1)
    trade = c.trade(0.4)
    ok = r.returncode == 0 and trade is None and 'sellers:' in c.logs() and c.exchange.poll() is None
    return ok, 'SELL entered the waiting book; no trade was emitted.' if ok else 'Waiting SELL was not confirmed.'


@case(4, 'Incoming buy matches a resting sell', 'One 100-share trade executes at the resting sell price of 10.', 'exchange.py', 69, 83)
def t04(c):
    c.start()
    c.cli(side='SELL', price='10', user='Seller')
    c.cli(side='BUY', price='12', user='Buyer')
    trade = c.trade()
    return trade == dict(stock='XYZ', buyer='Buyer', seller='Seller', price=10.0, quantity=100), str(trade)


@case(5, 'Incoming sell matches a resting buy', 'One 100-share trade executes at the resting buy price of 12.', 'exchange.py', 85, 99)
def t05(c):
    c.start()
    c.cli(side='BUY', price='12', user='Buyer')
    c.cli(side='SELL', price='10', user='Seller')
    trade = c.trade()
    return trade == dict(stock='XYZ', buyer='Buyer', seller='Seller', price=12.0, quantity=100), str(trade)


@case(6, 'Prices that do not cross', 'BUY at 9 and SELL at 10 remain unmatched.', 'exchange.py', 66, 99)
def t06(c):
    c.start()
    c.cli(side='BUY', price='9')
    c.cli(side='SELL', price='10', user='Seller')
    c.wait_orders(2)
    trade = c.trade(0.5)
    return trade is None and len(c.audit()) == 2, 'Two orders logged; no trade.'


@case(7, 'Stock separation', 'Matching prices in different stocks do not generate a trade.', 'exchange.py', 57, 67)
def t07(c):
    c.start()
    c.cli(side='BUY', stock='AAA')
    c.cli(side='SELL', stock='BBB', user='Seller')
    c.wait_orders(2)
    trade = c.trade(0.5)
    return trade is None and len(c.audit()) == 2, 'AAA and BBB orders remained separate.'


@case(8, 'Filled order removed from the book', 'One resting sell and two incoming buys produce only one trade.', 'exchange.py', 69, 83)
def t08(c):
    c.start()
    c.cli(side='SELL', user='Seller')
    c.cli(user='Buyer1')
    first = c.trade()
    c.cli(user='Buyer2')
    second = c.trade(0.5)
    return first is not None and second is None, 'One trade occurred; the second buy remained unmatched.'


def reject_cli(c, **kwargs):
    r = c.cli(**kwargs)
    pending = c.channel.queue_declare(queue='orders', durable=True).method.message_count
    ok = r.returncode != 0 and 'Traceback' not in r.stderr and pending == 0
    return ok, f'Exit {r.returncode}; queued orders={pending}; traceback={"Traceback" in r.stderr}.'


@case(9, 'Zero quantity rejected', 'Quantity 0 is rejected before publishing, with no traceback.', 'sendOrder.py', 16, 24)
def t09(c):
    return reject_cli(c, quantity='0')


@case(10, 'Negative quantity rejected', 'Quantity -100 is rejected before publishing, with no traceback.', 'sendOrder.py', 16, 24)
def t10(c):
    return reject_cli(c, quantity='-100')


@case(11, 'Unsupported positive quantity rejected', 'Quantity 50 is rejected because this prototype requires 100.', 'sendOrder.py', 16, 24)
def t11(c):
    return reject_cli(c, quantity='50')


@case(12, 'Non-integer quantity rejected', 'Quantity 100.5 is rejected by argument parsing.', 'sendOrder.py', 7, 15)
def t12(c):
    return reject_cli(c, quantity='100.5')


@case(13, 'Zero price rejected', 'Price 0 is rejected before publishing, with no traceback.', 'sendOrder.py', 16, 24)
def t13(c):
    return reject_cli(c, price='0')


@case(14, 'Negative price rejected', 'Price -1 is rejected before publishing, with no traceback.', 'sendOrder.py', 16, 24)
def t14(c):
    return reject_cli(c, price='-1')


@case(15, 'Nonnumeric price rejected', 'Price abc is rejected by argument parsing.', 'sendOrder.py', 7, 15)
def t15(c):
    return reject_cli(c, price='abc')


@case(16, 'Unsupported side rejected by CLI', 'Side HOLD is rejected before publishing.', 'sendOrder.py', 7, 15)
def t16(c):
    return reject_cli(c, side='HOLD')


@case(17, 'Malformed endpoint handled', 'Endpoint localhost is rejected without a traceback.', 'sendOrder.py', 25, 32)
def t17(c):
    return reject_cli(c, endpoint='localhost')


@case(18, 'Unavailable broker handled by sender', 'A refused local broker connection produces a readable error and exits.', 'sendOrder.py', 43, 49)
def t18(c):
    r = c.cli(endpoint='127.0.0.1:5698')
    ok = r.returncode != 0 and 'cannot reach RabbitMQ' in r.stdout and 'Traceback' not in r.stderr
    return ok, f'Exit {r.returncode}; friendly connection error={"cannot reach RabbitMQ" in r.stdout}.'


@case(19, 'Order audit event and UTC timestamp', 'Each received valid order is appended as an ORDER event with its fields and a timezone-aware UTC timestamp.', 'audit_log.py', 1, 27)
def t19(c):
    c.start()
    data = c.order()
    c.wait_orders(1)
    events = c.audit()
    ok = len(events) == 1 and events[0]['event'] == 'ORDER' and events[0]['data'] == data
    if events:
        stamp = datetime.fromisoformat(events[0]['timestamp'])
        ok = ok and stamp.utcoffset().total_seconds() == 0
    return bool(ok), json.dumps(events)


@case(20, 'Trade audit event matches emitted trade', 'Two valid matched orders create two ORDER events and one TRADE event containing the emitted trade.', 'audit_log.py', 8, 31)
def t20(c):
    c.start()
    c.cli(side='SELL', user='Seller')
    c.cli(user='Buyer')
    trade = c.trade()
    time.sleep(0.08)
    events = c.audit()
    trades = [x for x in events if x['event'] == 'TRADE']
    ok = len(events) == 3 and len(trades) == 1 and trades[0]['data'] == trade
    if trades:
        ok = ok and datetime.fromisoformat(trades[0]['timestamp']).utcoffset().total_seconds() == 0
    return bool(ok), f'ORDER events={sum(x["event"] == "ORDER" for x in events)}; TRADE events={len(trades)}.'


@case(21, 'Audit file survives exchange restart', 'Previously written audit events remain and new events append after a restart.', 'audit_log.py', 1, 26)
def t21(c):
    c.start()
    c.cli(stock='AAA')
    c.wait_orders(1)
    before = c.audit()
    c.stop_exchange()
    c.start()
    c.cli(stock='BBB')
    c.wait_orders(2)
    after = c.audit()
    return len(before) == 1 and len(after) == 2 and after[0] == before[0], f'Before restart={len(before)} events; after restart={len(after)} events.'


@case(22, 'Open order survives exchange restart', 'A resting SELL at 10 is restored after restarting the exchange and matches a new BUY at 10.', 'exchange.py', 29, 31)
def t22(c):
    c.start()
    c.cli(side='SELL', user='Seller')
    c.wait_orders(1)
    c.stop_exchange()
    c.start()
    c.cli(user='Buyer')
    c.wait_orders(2)
    trade = c.trade()
    return trade is not None, 'No trade after restart: the pre-restart resting sell was not restored.' if trade is None else str(trade)


@case(23, 'Malformed JSON rejected without crash', 'The exchange rejects malformed JSON and continues processing valid orders.', 'exchange.py', 57, 69)
def t23(c):
    c.start()
    c.publish('{broken json')
    c.wait_orders(1, 0.4)
    running = c.exchange.poll() is None
    c.note(f'Exchange still running={running}')
    return running and 'JSONDecodeError' not in c.logs(), f'Exchange still running={running}; JSONDecodeError={"JSONDecodeError" in c.logs()}.'


@case(24, 'Missing side rejected without crash', 'An order with no side field is rejected without stopping the exchange.', 'exchange.py', 57, 69)
def t24(c):
    c.start()
    c.publish(dict(user='Nguyen', stock='XYZ', quantity=100, price=10))
    c.wait_orders(1)
    time.sleep(0.12)
    running = c.exchange.poll() is None
    return running and 'KeyError' not in c.logs(), f'Exchange still running={running}; KeyError={"KeyError" in c.logs()}.'


@case(25, 'Exchange rejects an invalid side', 'A raw HOLD order is rejected and cannot act as a sell order.', 'exchange.py', 57, 99)
def t25(c):
    c.start()
    c.order(user='InvalidSide', side='HOLD')
    c.wait_orders(1)
    c.cli(user='Buyer')
    trade = c.trade()
    return trade is None and 'InvalidSide' not in c.logs().split('sellers:')[-1], 'Invalid HOLD order produced a trade: ' + str(trade) if trade else 'No trade.'


@case(26, 'Exchange rejects an invalid quantity', 'A raw SELL for 50 shares is rejected and cannot produce a 100-share trade.', 'exchange.py', 34, 69)
def t26(c):
    c.start()
    c.order(user='WrongQuantity', side='SELL', quantity=50)
    c.cli(user='Buyer')
    trade = c.trade()
    return trade is None, 'Input quantity=50; emitted trade=' + str(trade)


@case(27, 'NaN price rejected by sender', 'A non-finite price is rejected before publishing.', 'sendOrder.py', 10, 24)
def t27(c):
    return reject_cli(c, price='nan')


@case(28, 'Duplicate delivery does not duplicate trading', 'Re-delivery of the same order_id is processed once, so two sells produce only one trade.', 'exchange.py', 57, 83)
def t28(c):
    c.start()
    data = dict(user='Buyer', side='BUY', quantity=100, price=10, stock='XYZ', order_id='duplicate-001')
    c.publish(data)
    c.publish(data)
    c.wait_orders(2)
    c.cli(side='SELL', user='Seller1')
    first = c.trade()
    c.cli(side='SELL', user='Seller2')
    second = c.trade()
    return first is not None and second is None, f'Trades for one duplicated order_id={int(first is not None) + int(second is not None)}.'


@case(29, 'Exchange rejects negative raw price', 'A raw negative-price sell cannot produce a negative-price trade.', 'exchange.py', 57, 83)
def t29(c):
    c.start()
    c.order(user='InvalidPrice', side='SELL', price=-1)
    c.cli(user='Buyer')
    trade = c.trade()
    return trade is None, 'Negative-price order result=' + str(trade)


@case(30, 'GUI displays a live trade', 'The real Tkinter window updates to XYZ $10.00 with the correct buyer and seller.', 'trading_gui.py', 49, 61)
def t30(c):
    if not os.environ.get('DISPLAY'):
        raise RuntimeError('GUI test requires an X display; test not executed.')
    c.start()
    observer = '''import json, runpy, sys, tkinter as tk\noriginal=tk.Tk.mainloop\ndef observed(root,*args,**kwargs):\n def collect():\n  texts=[]\n  def visit(widget):\n   try:\n    value=widget.cget("text")\n    if value: texts.append(value)\n   except tk.TclError: pass\n   for child in widget.winfo_children(): visit(child)\n  visit(root)\n  print("GUI_WIDGET_TEXT="+json.dumps(texts),flush=True)\n  root.destroy()\n root.after(3000,collect)\n return original(root,*args,**kwargs)\ntk.Tk.mainloop=observed\nsys.argv=["trading_gui.py",sys.argv[1]]\nrunpy.run_path("trading_gui.py",run_name="__main__")\n'''
    (c.directory / 'observe_gui.py').write_text(observer)
    path = c.directory / 'gui.log'
    handle = path.open('w')
    process = subprocess.Popen([sys.executable, '-u', 'observe_gui.py', c.args.endpoint],
                               cwd=c.directory, stdout=handle, stderr=subprocess.STDOUT)
    c.processes.append((process, path))
    c.handles.append(handle)
    time.sleep(0.8)
    c.cli(side='SELL', user='Seller')
    c.cli(user='Buyer')
    c.trade()
    time.sleep(0.4)
    from PIL import ImageGrab
    ImageGrab.grab().save(c.directory / 'gui_desktop.png')
    process.wait(timeout=6)
    actual = path.read_text()
    ok = 'XYZ:  $10.00' in actual and 'Last trade: Buyer bought XYZ from Seller' in actual
    return ok, actual.strip()


@case(31, 'Queued order survives broker restart', 'An order queued while the exchange is stopped remains available after a broker application restart.', 'sendOrder.py', 51, 59)
def t31(c):
    if not c.args.broker_control:
        raise RuntimeError('Broker restart requires --broker-control; test not executed.')
    r = c.cli()
    before = c.channel.queue_declare(queue='orders', durable=True).method.message_count
    c.note(f'Queued before broker restart={before}')
    c.connection.close()
    command = shlex.split(c.args.broker_control)
    stopped = c.command(command + ['stop_app'], timeout=30)
    started = c.command(command + ['start_app'], timeout=30)
    if stopped.returncode != 0 or started.returncode != 0:
        raise RuntimeError('Broker control failed; recovery outcome cannot be established.')
    c.connection = pika.BlockingConnection(pika.ConnectionParameters(host=c.args.host, port=c.args.port))
    c.channel = c.connection.channel()
    after = c.channel.queue_declare(queue='orders', durable=True).method.message_count
    c.note(f'Queued after broker restart={after}')
    return r.returncode == 0 and before == 1 and after == 1, f'Queued before restart={before}; after restart={after}.'


def main():
    script_dir = Path(__file__).resolve().parent
    default_repo = script_dir if (script_dir / 'exchange.py').is_file() else script_dir.parent
    parser = argparse.ArgumentParser(description='Run Trading acceptance tests.')
    parser.add_argument('--repo', type=Path, default=default_repo)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--endpoint', default='127.0.0.1:5679')
    parser.add_argument('--isolated-broker', action='store_true')
    parser.add_argument('--tests', help='Comma-separated test numbers; omitted means all.')
    parser.add_argument('--broker-control', help='Command prefix for the dedicated broker, e.g. docker exec pbt205-tests rabbitmqctl')
    args = parser.parse_args()
    args.host, port = args.endpoint.rsplit(':', 1)
    args.port = int(port)
    if not args.isolated_broker or args.host not in ('localhost', '127.0.0.1'):
        parser.error('Use a dedicated local broker and explicitly pass --isolated-broker.')
    args.repo = args.repo.resolve()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=True)
    selected = set(map(int, args.tests.split(','))) if args.tests else None
    commit = subprocess.check_output(['git', '-C', str(args.repo), 'rev-parse', 'HEAD'], text=True).strip()
    started = datetime.now(timezone.utc)
    evidence = dict(commit=commit, source_repository='https://github.com/Sha976aus/PBT205-A3-Trading-Extension',
                    started_utc=started.isoformat(), started_sydney=started.astimezone(ZoneInfo('Australia/Sydney')).isoformat(),
                    environment=dict(platform=platform.platform(), python=sys.version.split()[0], pika=pika.__version__, endpoint=args.endpoint),
                    source_sha256={name: hashlib.sha256((args.repo/name).read_bytes()).hexdigest() for name in SOURCES},
                    tests=[])
    probe = pika.BlockingConnection(pika.ConnectionParameters(host=args.host, port=args.port))
    evidence['environment']['broker'] = {k: (v.decode() if isinstance(v, bytes) else str(v))
                                         for k,v in probe._impl.server_properties.items() if k in ('product','version')}
    probe.close()
    for number, title, expected, source, start, end, fn in CASES:
        if selected and number not in selected:
            continue
        t0 = time.monotonic()
        record = dict(id=f'T{number:02d}', title=title, expected=expected,
                      executed_sydney=datetime.now(ZoneInfo('Australia/Sydney')).isoformat(),
                      source=source, line_start=start, line_end=end, test_code=inspect.getsource(fn))
        ctx = None
        try:
            ctx = Check(args, number)
            passed, actual = fn(ctx)
            record.update(status='PASS' if passed else 'FAIL', actual=actual)
        except Exception as error:
            record.update(status='ERROR', actual=f'{type(error).__name__}: {error}')
        finally:
            if ctx:
                ctx.finish()
                record['transcript'] = '\n'.join(ctx.transcript)
            else:
                record['transcript'] = record['actual']
        record['duration_seconds'] = round(time.monotonic()-t0, 3)
        lines = (args.repo/source).read_text().splitlines()
        record['source_code'] = '\n'.join(f'{i+1:3d}  {line}' for i,line in enumerate(lines) if start <= i+1 <= end)
        (args.output / f'{record["id"]}.txt').write_text(record['transcript'])
        evidence['tests'].append(record)
        (args.output/'results.json').write_text(json.dumps(evidence, indent=2))
        print(f'{record["id"]}: {record["status"]} - {title} - {record["actual"][:240]}', flush=True)
    finished = datetime.now(timezone.utc)
    evidence['finished_utc'] = finished.isoformat()
    evidence['elapsed_seconds'] = round((finished-started).total_seconds(), 3)
    evidence['summary'] = {status: sum(x['status'] == status for x in evidence['tests'])
                           for status in ('PASS','FAIL','ERROR')}
    (args.output/'results.json').write_text(json.dumps(evidence, indent=2))
    print(json.dumps(evidence['summary']), flush=True)
    return int(evidence['summary']['FAIL'] > 0 or evidence['summary']['ERROR'] > 0)


if __name__ == '__main__':
    sys.exit(main())
