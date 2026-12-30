
import json
import uuid
import pika

credentials = pika.PlainCredentials("darts", "change-me")

connection = pika.BlockingConnection(
    pika.ConnectionParameters(
        host="localhost",
        port=5672,
        virtual_host="/",
        credentials=credentials
    )
)

channel = connection.channel()

# Create a temporary response queue
result = channel.queue_declare(queue="", exclusive=True)
callback_queue = result.method.queue

correlation_id = str(uuid.uuid4())
response = None

def on_response(ch, method, properties, body):
    global response
    if properties.correlation_id == correlation_id:
        response = json.loads(body)

channel.basic_consume(
    queue=callback_queue,
    on_message_callback=on_response,
    auto_ack=True
)

# Create a player
request = {
    "request_id": correlation_id,
    "action": "player.create",
    "data": {
        "name": "Test Player",
        "pin_hash": "test-hash-not-for-production",
        "is_guest": True
    }
}

channel.basic_publish(
    exchange="",
    routing_key="database.commands",
    properties=pika.BasicProperties(
        reply_to=callback_queue,
        correlation_id=correlation_id,
        content_type="application/json"
    ),
    body=json.dumps(request)
)

print("Request sent. Waiting for response...")

while response is None:
    connection.process_data_events(time_limit=5)

print("Response received:")
print(json.dumps(response, indent=2))

connection.close()
