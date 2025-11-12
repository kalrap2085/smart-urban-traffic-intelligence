#Read Video Frames using OpenCV and store frames in HDFS as frames will be large to send it in kafka
#Later, Metadata will be sent to kafka with hdfs frame path using AVRO with Schema Registry

import cv2
from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer
import uuid
import datetime
from hdfs import InsecureClient
import time
import os


BOOTSTRAP_SERVER = 'kafka:29092'
SCHEMA_REGISTRY_URL = 'http://schema-registry:8081' 

HDFS_NAMENODE = 'http://namenode:9870'  
HDFS_PATH = "/user/spark/output"
client = InsecureClient(HDFS_NAMENODE, user='hdfs')


script_dir = os.path.dirname(os.path.abspath(__file__))
schema_path = os.path.join(script_dir, "raw_metadata_schema.avsc")
schema = avro.load(schema_path)

conf = {'bootstrap.servers': BOOTSTRAP_SERVER,
        'schema.registry.url': SCHEMA_REGISTRY_URL
        }

producer = AvroProducer(conf, default_value_schema = schema)

#Frames will be too large for kafka so, storing each frame in HDFS and sending only its HDFS path + metadata to kafka
def save_frame_hdfs(frame):
    key = f"frames/{uuid.uuid4()}.jpg"
    _, frame_bytes = cv2.imencode('.jpg', frame)
    with client.write(f"{HDFS_PATH}/{key}", overwrite = True) as writer:
        writer.write(frame_bytes.tobytes())
    return f"{HDFS_PATH}/{key}"

#Producing Raw metadata and sending it with HDFS path to kafka
def produce_frame_metadata(frame, camera, location):
    try:
        errors = []
        
        #validate if timestamp is correct
        try:
            timestamp = datetime.datetime.utcnow().isoformat()
        except Exception:
            errors.append("Invalid Timestamp")
            
        # validate if frame is not empty
        if frame is None or frame.size == 0:
            errors.append("Empty Frame")
        
        if errors:
            raise ValueError(", ".join(errors))
            
        #If there is no validation, save the frame to HDFS and send metadata to kafka    
        hdfs_path = save_frame_hdfs(frame)
        
        raw_metadata = {'timestamp':timestamp,
                        'camera_id' : camera,
                        'location' : location,
                        'hdfs_path' : hdfs_path
                        }
        producer.produce(topic = 'raw_metadata', value=raw_metadata)
    except Exception as e:
        print(f"Validation/Processing error is {e}")
        error_metadata = {'timestamp':timestamp,
                          'camera_id' : camera,
                          'location' : location,
                          'error' : str(e)
                        }
        producer.produce(topic = 'raw_metadata_dlt', value=error_metadata)
    finally:
        producer.flush()
    

path = "/app/input-data/HCVR_ch3_main_20250725111500_20250725113314.asf"

cap = cv2.VideoCapture(path)
if not cap.isOpened():
    print("Error opening video file")
    exit()

#Applying sleep for 1/fps interval    
fps = cap.get(cv2.CAP_PROP_FPS) or 30
delay = 1/fps
frame_num = 0

#Using OpenCV to read video file, simulating the real-time cctv stream
while cap.isOpened():
    ret, frame = cap.read()
    if not ret:
        break
    
    frame_num += 1
    
    produce_frame_metadata(frame, "CAM_HYD_1", "Jubilee Hills")
    time.sleep(delay)
    
cap.release()