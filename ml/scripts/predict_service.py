import paho.mqtt.client as mqtt
import json
import numpy as np
import tensorflow as tf
import joblib
import time
from datetime import datetime

# Load model and scaler
print("="*60)
print("Air Quality ML Prediction Service")
print("="*60)
print("\nLoading model...")

try:
    model = tf.keras.models.load_model('/app/models/air_quality_model.h5')
    scaler = joblib.load('/app/models/scaler.pkl')
    
    with open('/app/models/metadata.json', 'r') as f:
        metadata = json.load(f)
    
    print(f"✓ Model loaded successfully!")
    print(f"  Trained: {metadata['trained_at']}")
    print(f"  Accuracy: {metadata['test_accuracy']:.2%}")
    print(f"  Features: {metadata['input_features']}")
    
except Exception as e:
    print(f"❌ Error loading model: {e}")
    exit(1)

# MQTT settings
MQTT_BROKER = "mosquitto-broker"
MQTT_PORT = 1883
SENSOR_TOPIC = "airquality/sensor1"
PREDICTION_TOPIC = "airquality/predictions"
OLED_TOPIC = "airquality/oled_display"  # NEW: Topic for OLED updates

prediction_count = 0

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        print(f"\n✓ Connected to MQTT broker")
        client.subscribe(SENSOR_TOPIC)
        print(f"✓ Subscribed to: {SENSOR_TOPIC}")
        print(f"✓ Publishing predictions to: {PREDICTION_TOPIC}")
        print(f"✓ Publishing OLED updates to: {OLED_TOPIC}")
        print("\n" + "="*60)
        print("Waiting for sensor data...")
        print("="*60 + "\n")
    else:
        print(f"❌ Connection failed with code {rc}")

def predict_air_quality(data):
    """Make prediction from sensor data (3 features)"""
    try:
        # Extract only the 3 features we trained on
        features = np.array([[
            data['temp'],
            data['hum'],
            data['airquality']
        ]])
        
        # Scale features
        features_scaled = scaler.transform(features)
        
        # Predict
        prediction = model.predict(features_scaled, verbose=0)
        predicted_class = np.argmax(prediction[0])
        confidence = float(prediction[0][predicted_class])
        
        status_names = metadata['output_classes']
        predicted_status = status_names[predicted_class]
        
        return {
            'predicted_status': predicted_status,
            'predicted_class': int(predicted_class),
            'confidence': confidence,
            'probabilities': {
                status: float(prob) 
                for status, prob in zip(status_names, prediction[0])
            }
        }
    except Exception as e:
        print(f"❌ Prediction error: {e}")
        return None

def format_oled_message(data, prediction):
    """Format message for ESP32 OLED display"""
    # Create compact message for OLED
    oled_data = {
        'temp': data['temp'],
        'hum': data['hum'],
        'airquality': data['airquality'],
        'ml_status': prediction['predicted_status'],
        'ml_confidence': int(prediction['confidence'] * 100),  # Convert to percentage
        'alert': prediction['predicted_status'] != data['status']
    }
    return oled_data

def on_message(client, userdata, msg):
    """Process incoming sensor data"""
    global prediction_count
    
    try:
        # Parse sensor data
        data = json.loads(msg.payload.decode())
        
        prediction_count += 1
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        print(f"[{prediction_count}] {timestamp}")
        print(f"  Sensor: T={data['temp']:.1f}°C, H={data['hum']:.1f}%, AQ={data['airquality']}")
        print(f"  Current status: {data['status']}")
        
        # Make prediction
        prediction = predict_air_quality(data)
        
        if prediction:
            # Full prediction result
            result = {
                **data,
                'ml_prediction': prediction['predicted_status'],
                'ml_confidence': prediction['confidence'],
                'ml_probabilities': prediction['probabilities'],
                'timestamp': time.time()
            }
            
            # Publish full prediction to Node-RED/InfluxDB
            client.publish(PREDICTION_TOPIC, json.dumps(result))
            
            # Publish compact format to ESP32 OLED
            oled_message = format_oled_message(data, prediction)
            client.publish(OLED_TOPIC, json.dumps(oled_message))
            
            print(f"  ML Prediction: {prediction['predicted_status']} ({prediction['confidence']:.1%})")
            
            # Show probability distribution
            print(f"  Probabilities:")
            for status, prob in prediction['probabilities'].items():
                bar = "█" * int(prob * 20)
                print(f"    {status:12s}: {bar:20s} {prob:.1%}")
            
            # Alert if disagreement
            if prediction['predicted_status'] != data['status']:
                print(f"  ⚠️  DISAGREEMENT: ML={prediction['predicted_status']}, Sensor={data['status']}")
                print(f"  → OLED alert sent to ESP32")
            else:
                print(f"  ✓ Agreement with sensor")
            
            print()
    
    except Exception as e:
        print(f"❌ Error: {e}")
        import traceback
        traceback.print_exc()

# Setup MQTT client
print("\nConnecting to MQTT broker...")
client = mqtt.Client()
client.on_connect = on_connect
client.on_message = on_message

try:
    client.connect(MQTT_BROKER, MQTT_PORT, 60)
    client.loop_forever()
except KeyboardInterrupt:
    print("\n\nShutting down...")
    client.disconnect()
except Exception as e:
    print(f"❌ Connection error: {e}")
