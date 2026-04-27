import sys
import json
import logging
from random import seed, randint
from mqtt.mqtt_wrapper import MQTTWrapper
from statistics import mean
import paho.mqtt.client as mqtt
import re


DATA_TOPIC = "location/+/chaossensor/+/+/data"

DATA_MAX = 42

data_dic = {}

REGEX_PATTERN = "location\/(.*)\/chaossensor\/(.*)\/(.*)\/data"

def on_message_tick(client, userdata, msg:mqtt.MQTTMessage):
    """
    Callback function that processes messages from the tick generator topic.
    It generates a random sensor value and publishes it along with the tick's timestamp.
    
    Parameters:
    client (MQTT client): The MQTT client instance
    userdata: User-defined data (not used here)
    msg (MQTTMessage): The message containing the tick timestamp
    """
    keys = re.search(REGEX_PATTERN, msg.topic) 

    # Extract the timestamp from the tick message and decode it from UTF-8
    ts_iso = msg.payload.decode("utf-8")
    data = json.loads(ts_iso)

    data_dic[msg.topic].append(data["payload"])

    if len(data_dic[msg.topic]) >= DATA_MAX:
        average = mean(data_dic[msg.topic])
        data_dic[msg.topic].pop(0)
        data = {"payload": average, "timestamp": data["timestamp"]}

        CHAOS_DATA_TOPIC = f"location/{keys.group(1)}/chaossensor/{keys.group(2)}/{keys.group(3)}/average"
        client.publish(CHAOS_DATA_TOPIC, json.dumps(data))

def main():
    """
    Main function to initialize the MQTT client, set up subscriptions, 
    and start the message loop.
    """
    
    # Initialize the MQTT client and connect to the broker
    mqtt = MQTTWrapper('mqttbroker', 1883, name='chaossensor_1')
    
    # Subscribe to the tick topic
    mqtt.subscribe(DATA_TOPIC)
    # Subscribe with a callback function to handle incoming tick messages
    mqtt.subscribe_with_callback(DATA_TOPIC, on_message_tick)
    
    try:
        # Start the MQTT loop to process incoming and outgoing messages
        mqtt.loop_forever()
    except (KeyboardInterrupt, SystemExit):
        # Gracefully stop the MQTT client and exit the program on interrupt
        mqtt.stop()
        sys.exit("KeyboardInterrupt -- shutdown gracefully.")

if __name__ == '__main__':
    main()