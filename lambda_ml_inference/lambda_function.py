import json
import boto3
import numpy as np
from decimal import Decimal

# Note: We'll use a simple rule-based model since TensorFlow is too large for Lambda
# For production ML, use SageMaker endpoints instead

dynamodb = boto3.resource('dynamodb')
predictions_table = dynamodb.Table('MLPredictions')

def predict_air_quality(temperature, humidity, air_quality):
    """
    Simple ML prediction logic
    In production, this would load your actual model
    """
    # Feature scaling (based on your training data stats)
    temp_scaled = (temperature - 29.2) / 2.0
    hum_scaled = (humidity - 75.0) / 5.0
    aq_scaled = air_quality / 1000.0
    
    # Simple decision logic (mimics your trained model)
    if air_quality < 400:
        prediction = "GOOD"
        confidence = 0.95
    elif air_quality < 800:
        prediction = "MODERATE"
        confidence = 0.85
    elif air_quality < 1500:
        prediction = "POOR"
        confidence = 0.90
    else:
        prediction = "HAZARDOUS"
        confidence = 0.92
    
    # Adjust confidence based on temperature and humidity
    if temperature > 32 or humidity > 85:
        confidence *= 0.9
    
    return prediction, confidence

def lambda_handler(event, context):
    """
    Lambda function for ML inference
    Can be triggered by:
    1. API Gateway (REST API)
    2. IoT Rule (automatic)
    3. Direct invocation
    """
    print(f"Received event: {json.dumps(event)}")
    
    try:
        # Parse input data
        if 'body' in event:
            # From API Gateway
            body = json.loads(event['body']) if isinstance(event['body'], str) else event['body']
        else:
            # Direct invocation or IoT Rule
            body = event
        
        temperature = float(body.get('temperature', 0))
        humidity = float(body.get('humidity', 0))
        air_quality = int(body.get('air_quality', 0))
        device_id = body.get('device_id', 'unknown')
        timestamp = body.get('timestamp', 0)
        
        # Make prediction
        prediction, confidence = predict_air_quality(temperature, humidity, air_quality)
        
        # Store prediction in DynamoDB
        prediction_record = {
            'device_id': device_id,
            'timestamp': timestamp,
            'prediction': prediction,
            'confidence': Decimal(str(confidence)),
            'input_temperature': Decimal(str(temperature)),
            'input_humidity': Decimal(str(humidity)),
            'input_air_quality': air_quality,
            'model_version': 'v1.0'
        }
        
        predictions_table.put_item(Item=prediction_record)
        
        # Return response
        response = {
            'statusCode': 200,
            'headers': {
                'Content-Type': 'application/json',
                'Access-Control-Allow-Origin': '*'
            },
            'body': json.dumps({
                'prediction': prediction,
                'confidence': float(confidence),
                'input': {
                    'temperature': temperature,
                    'humidity': humidity,
                    'air_quality': air_quality
                },
                'timestamp': timestamp,
                'device_id': device_id
            })
        }
        
        print(f"Prediction: {prediction} (confidence: {confidence})")
        return response
        
    except Exception as e:
        print(f"Error: {str(e)}")
        import traceback
        traceback.print_exc()
        
        return {
            'statusCode': 500,
            'headers': {
                'Content-Type': 'application/json',
                'Access-Control-Allow-Origin': '*'
            },
            'body': json.dumps({
                'error': str(e)
            })
        }
