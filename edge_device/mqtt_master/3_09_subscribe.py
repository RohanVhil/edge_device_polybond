import pika
import time
from control import control_base as ctrl
import json
from mqtt_master import livedata

RABBITMQ_HOST = '3.110.77.154'
RABBITMQ_USER = 'enercog'
RABBITMQ_PASS = 'prod_enercog'
PUBLISH_INTERVAL_SEC = 5
PUBLISH_ROUTING_KEY = 'live_data.polybond'
LISTEN_QUEUE = 'command.polybond'
LISTEN_ROUTING_KEY = 'command.polybond'
EXCHANGE_NAME = 'rpi'

def isValidJson(json_string):
    try:
        json.loads(json_string)
        return True
    except (json.JSONDecodeError, ValueError):
        return False

def start_subscriber():
    while True:
        try:
            credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
            connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST, credentials=credentials))
            channel = connection.channel()

            channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type='topic', durable=True)
            result = channel.queue_declare(queue='command.polybond', durable=True, exclusive=False, arguments={"x-message-ttl": 60000})
            queue_name = result.method.queue

            channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name, routing_key=LISTEN_ROUTING_KEY)

            print(' [*] Waiting for messages. To exit press CTRL+C')

            def callback(ch, method, properties, body):
                try:
                    print(f" [x] Received {body.decode()}")
                    message = body.decode()
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    
                    if isValidJson(message):
                        print("json is valid")
                    else:
                        if(message == "LIVE_DATA_START"):
                            print("Starting Live Data")
                            ctrl.startLiveData()
                        elif(message == "LIVE_DATA_STOP"):
                            print("Stopping Live Data")
                            ctrl.stopLiveData()
                        elif(message == "LIVE_DATA_ONCE"):
                            print("Sending Live Data Once")
                            livedata.livdataHandler(ctrl.getLivePower())
                        
                        print("[!] Invalid JSON received")

                except Exception as e:
                    print(f"[!] Error in message callback: {e}")

            channel.basic_consume(queue=queue_name, on_message_callback=callback)
            channel.start_consuming()

        except Exception as e:
            print(f"[!] Subscriber error: {e}")
            time.sleep(5) 

if __name__ == '__main__':
    start_subscriber()
