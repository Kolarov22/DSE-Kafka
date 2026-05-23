import time
import matplotlib.pyplot as plt
from confluent_kafka import Producer, Consumer, KafkaError

exp1_results = []
exp2_results = []

SIMULATED_LOADS = [100, 500, 1000, 5000, 10000, 30000]
PAYLOAD_SIZES = [1024, 10 * 1024, 100 * 1024, 256 * 1024]
BOOTSTRAP_SERVERS = '127.0.0.1:9091,127.0.0.1:9092,127.0.0.1:9093'
TOPIC = 'benchmarks'

config = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "acks": 1,
}


def run_throughput_benchmark(load):
    producer = Producer(config)

    start_time = time.perf_counter()

    for i in range(load):
        producer.produce(TOPIC, key=str(i), value=f"Simple message")

        if i % 100 == 0:
            producer.poll(0)

    producer.flush()

    end_time = time.perf_counter()

    elapsed_time = end_time - start_time
    print(f"Time taken to produce {load} messages: {elapsed_time:.2f} seconds")

    msgs_per_second = load / (end_time - start_time)
    print(f"Messages per second: {msgs_per_second}")



    return elapsed_time, msgs_per_second

def run_payload_benchmark(payload_size):
    producer = Producer(config)

    payload = 'x' * payload_size

    start_time = time.perf_counter()

    for i in range(1000):
        producer.produce(TOPIC, key=str(i), value=payload)

        if i % 100 == 0:
            producer.poll(0)

    producer.flush()

    end_time = time.perf_counter()

    elapsed_time = end_time - start_time
    print(f"Time taken to produce 1000 messages of size {payload_size} bytes: {elapsed_time:.2f} seconds")

    msgs_per_second = 1000 / (end_time - start_time)
    print(f"Messages per second: {msgs_per_second}")

    return elapsed_time, msgs_per_second

def plot_throughput_results(results):
    loads = [result[0] for result in results]
    elapsed_times = [result[1] for result in results]
    msgs_per_second = [result[2] for result in results]

    plt.figure(figsize=(12, 6))

    plt.subplot(1, 2, 1)
    plt.plot(loads, elapsed_times, marker='o', color='blue')
    plt.title('Elapsed Time vs Load')
    plt.xlabel('Number of Messages')
    plt.ylabel('Elapsed Time (seconds)')
    plt.xscale('log')
    plt.grid()

    plt.subplot(1, 2, 2)
    plt.plot(loads, msgs_per_second, marker='o', color='orange')
    plt.title('Messages per Second vs Load')
    plt.xlabel('Number of Messages')
    plt.ylabel('Messages per Second')
    plt.xscale('log')
    plt.grid()

    plt.tight_layout()
    plt.show()

def plot_payload_results(results):
    payload_sizes = [result[0] for result in results]
    elapsed_times = [result[1] for result in results]
    msgs_per_second = [result[2] for result in results]

    plt.figure(figsize=(12, 6))

    plt.subplot(1, 2, 1)
    plt.plot(payload_sizes, elapsed_times, marker='o', color='green')
    plt.title('Elapsed Time vs Payload Size')
    plt.xlabel('Payload Size (bytes)')
    plt.ylabel('Elapsed Time (seconds)')
    plt.xscale('log')
    plt.grid()

    plt.subplot(1, 2, 2)
    plt.plot(payload_sizes, msgs_per_second, marker='o', color='red')
    plt.title('Messages per Second vs Payload Size')
    plt.xlabel('Payload Size (bytes)')
    plt.ylabel('Messages per Second')
    plt.xscale('log')
    plt.grid()

    plt.tight_layout()
    plt.show()



for load in SIMULATED_LOADS:
    elapsed_time, msgs_per_second = run_throughput_benchmark(load)
    exp1_results.append((load, elapsed_time, msgs_per_second))

plot_throughput_results(exp1_results)

print("-" * 30)

for payload_size in PAYLOAD_SIZES:
    elapsed_time, msgs_per_second = run_payload_benchmark(payload_size)
    exp2_results.append((payload_size, elapsed_time, msgs_per_second))

plot_payload_results(exp2_results)


