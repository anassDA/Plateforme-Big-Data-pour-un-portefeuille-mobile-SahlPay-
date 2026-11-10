import argparse
import json
import random
import time
from datetime import datetime, timezone, timedelta
import os
import sys

# Try importing kafka-python, provide helpful fallback message if in file mode
try:
    from kafka import KafkaProducer
except ImportError:
    KafkaProducer = None

CITIES = ["Casablanca", "Rabat", "Marrakech", "Fès", "Tanger", "Agadir", "Oujda", "Meknès", "Kénitra", "Tétouan"]
CHANNELS = ["QR", "APP", "USSD"]
STATUSES = ["INITIATED", "AUTHORIZED", "COMPLETED", "REJECTED", "REVERSED"]

# Predefined wallets & devices for realistic behavior
REGULAR_WALLETS = [f"W-{i:05d}" for i in range(1000, 3000)]
REGULAR_DEVICES = [f"D-{hex(i)[2:]:0>6}" for i in range(1000, 2500)]
MERCHANTS = [f"M-{i:03d}" for i in range(1, 301)]

# Wallet to default device mapping (normal users use 1-2 devices)
WALLET_TO_DEVICE = {w: random.choice(REGULAR_DEVICES) for w in REGULAR_WALLETS}
WALLET_TO_CITY = {w: random.choice(CITIES) for w in REGULAR_WALLETS}

# Injected Fraud Entities
SHARED_DEVICE_ID = "D-FRAUD-SHARED-999"
SHARED_DEVICE_WALLETS = [f"W-MULE-{i:03d}" for i in range(1, 25)]

CIRCULAR_WALLETS = ["W-CIRC-101", "W-CIRC-102", "W-CIRC-103", "W-CIRC-104"]
COLLECTOR_WALLET = "W-COLLECTOR-888"
FEEDER_WALLETS = [f"W-FEEDER-{i:03d}" for i in range(1, 35)]


def generate_event(base_time, tx_counter, scenario=None):
    tx_id = f"TX-{tx_counter:08d}"
    
    # 5% delay injection: up to 15 minutes in the past
    is_late = random.random() < 0.05
    delay_seconds = random.randint(300, 900) if is_late else 0
    event_timestamp = base_time - timedelta(seconds=delay_seconds)
    event_time_str = event_timestamp.strftime("%Y-%m-%dT%H:%M:%SZ")
    
    if scenario == "shared_device":
        payer = random.choice(SHARED_DEVICE_WALLETS)
        payee = random.choice(MERCHANTS)
        device = SHARED_DEVICE_ID
        city = "Casablanca"
        tx_type = "P2M"
        channel = "APP"
        status = random.choices(["COMPLETED", "REJECTED"], weights=[0.8, 0.2])[0]
        amount = round(random.uniform(50, 800), 2)
        
    elif scenario == "circular":
        step = random.randint(0, len(CIRCULAR_WALLETS) - 1)
        payer = CIRCULAR_WALLETS[step]
        payee = CIRCULAR_WALLETS[(step + 1) % len(CIRCULAR_WALLETS)]
        device = f"D-CIRC-{step:02d}"
        city = "Rabat"
        tx_type = "P2P"
        channel = "APP"
        status = "COMPLETED"
        amount = round(random.uniform(1500, 4500), 2)
        
    elif scenario == "collector":
        payer = random.choice(FEEDER_WALLETS)
        payee = COLLECTOR_WALLET
        device = f"D-FEED-{random.randint(1, 10):03d}"
        city = "Tanger"
        tx_type = "P2P"
        channel = "APP"
        status = "COMPLETED"
        amount = round(random.uniform(10, 49), 2) # small amounts (< 50 MAD)
        
    else:
        # Standard transaction
        is_p2m = random.random() < 0.70
        payer = random.choice(REGULAR_WALLETS)
        device = WALLET_TO_DEVICE[payer]
        city = WALLET_TO_CITY[payer]
        channel = random.choices(CHANNELS, weights=[0.55, 0.35, 0.10])[0]
        
        if is_p2m:
            tx_type = "P2M"
            payee = random.choice(MERCHANTS)
            amount = round(random.uniform(10.0, 1500.0), 2)
        else:
            tx_type = "P2P"
            payee = random.choice(REGULAR_WALLETS)
            while payee == payer:
                payee = random.choice(REGULAR_WALLETS)
            amount = round(random.uniform(20.0, 3000.0), 2)
            
        status = random.choices(
            STATUSES, 
            weights=[0.10, 0.10, 0.70, 0.08, 0.02]
        )[0]

    return {
        "tx_id": tx_id,
        "type": tx_type,
        "payer_wallet": payer,
        "payee_id": payee,
        "device_id": device,
        "city": city,
        "channel": channel,
        "status": status,
        "amount_mad": amount,
        "event_time": event_time_str
    }


def produce_file(output_path, total_events=50000):
    print(f"[*] Generating {total_events} events to {output_path}...")
    start_time = datetime.now(timezone.utc) - timedelta(hours=6)
    
    events_generated = 0
    tx_counter = 1
    
    os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
    
    with open(output_path, "w", encoding="utf-8") as f:
        while events_generated < total_events:
            sim_time = start_time + timedelta(seconds=int(events_generated * 0.4))
            
            # Decide scenario: 88% normal, 4% shared device, 4% circular, 4% collector
            r = random.random()
            if r < 0.04:
                scenario = "shared_device"
            elif r < 0.08:
                scenario = "circular"
            elif r < 0.12:
                scenario = "collector"
            else:
                scenario = None
                
            event = generate_event(sim_time, tx_counter, scenario)
            f.write(json.dumps(event) + "\n")
            events_generated += 1
            
            # 2% duplicate injection (same tx_id and status)
            if random.random() < 0.02 and events_generated < total_events:
                dup_event = dict(event)
                # Might arrive slightly after
                f.write(json.dumps(dup_event) + "\n")
                events_generated += 1
                
            tx_counter += 1
            
            if events_generated % 10000 == 0:
                print(f" -> Generated {events_generated}/{total_events} events...")
                
    print(f"[✓] File mode complete: {events_generated} lines generated in {output_path}")


def produce_kafka(bootstrap_servers, topic, rate=20):
    if KafkaProducer is None:
        print("[!] ERROR: 'kafka-python' library is required for --mode kafka. Install it with: pip install kafka-python")
        sys.exit(1)
        
    print(f"[*] Connecting to Kafka cluster at {bootstrap_servers}...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None
        )
    except Exception as e:
        print(f"[!] Connection failed: {e}")
        sys.exit(1)
        
    print(f"[✓] Connected! Streaming events to topic '{topic}' at ~{rate} events/second. Press Ctrl+C to stop.")
    
    interval = 1.0 / rate
    tx_counter = 1
    total_sent = 0
    
    try:
        while True:
            t0 = time.time()
            now = datetime.now(timezone.utc)
            
            r = random.random()
            if r < 0.05:
                scenario = "shared_device"
            elif r < 0.10:
                scenario = "circular"
            elif r < 0.15:
                scenario = "collector"
            else:
                scenario = None
                
            event = generate_event(now, tx_counter, scenario)
            key = event["payer_wallet"]
            producer.send(topic, key=key, value=event)
            total_sent += 1
            
            # 2% duplicates
            if random.random() < 0.02:
                producer.send(topic, key=key, value=event)
                total_sent += 1
                
            tx_counter += 1
            
            if total_sent % 100 == 0:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] Sent {total_sent} events to {topic}")
                
            elapsed = time.time() - t0
            sleep_time = max(0.0, interval - elapsed)
            if sleep_time > 0:
                time.sleep(sleep_time)
    except KeyboardInterrupt:
        print(f"\n[*] Stopped by user. Total sent: {total_sent}")
    finally:
        producer.flush()
        producer.close()


def main():
    parser = argparse.ArgumentParser(description="SahlPay Big Data Transaction Generator")
    parser.add_argument("--mode", choices=["file", "kafka"], required=True, help="Generation mode: 'file' or 'kafka'")
    parser.add_argument("--n", type=int, default=50000, help="Number of events to generate in file mode (default: 50000)")
    parser.add_argument("--out", type=str, default="data/transactions_history.jsonl", help="Output file path for file mode")
    parser.add_argument("--kafka-bootstrap", type=str, default="localhost:9092", help="Kafka bootstrap server(s)")
    parser.add_argument("--topic", type=str, default="transactions", help="Kafka topic name")
    parser.add_argument("--rate", type=int, default=20, help="Events per second in kafka mode (default: 20)")
    
    args = parser.parse_args()
    
    if args.mode == "file":
        produce_file(args.out, args.n)
    elif args.mode == "kafka":
        produce_kafka(args.kafka_bootstrap, args.topic, args.rate)

if __name__ == "__main__":
    main()
